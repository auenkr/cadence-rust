//! History service configuration: port of `go/service/history/config/config.go`.
//! `Config::new` is generated (see `memory/tools/gen_history_config.py`);
//! property key names/defaults come from
//! `go/common/dynamicconfig/dynamicproperties/constants.go`.

#![allow(clippy::type_complexity)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

pub use crate::config_collection::*;

/// Configuration for cadence-history service.
#[derive(Clone)]
pub struct Config {
    pub number_of_shards: i64,
    pub is_advanced_vis_config_exist: bool,
    pub enable_debug_mode: bool, // note that this value is initialized once on service start
    pub max_response_size: i64,
    pub range_size_bits: u32,
    /// HostName for machine running the service.
    pub host_name: String,
    // @generated field list (see gen_history_config.py)
    pub rps: Prop<i64>,
    pub max_id_length_warn_limit: Prop<i64>,
    pub domain_name_max_length: PropDomain<i64>,
    pub identity_max_length: PropDomain<i64>,
    pub workflow_id_max_length: PropDomain<i64>,
    pub signal_name_max_length: PropDomain<i64>,
    pub workflow_type_max_length: PropDomain<i64>,
    pub request_id_max_length: PropDomain<i64>,
    pub task_list_name_max_length: PropDomain<i64>,
    pub activity_id_max_length: PropDomain<i64>,
    pub activity_type_max_length: PropDomain<i64>,
    pub marker_name_max_length: PropDomain<i64>,
    pub timer_id_max_length: PropDomain<i64>,
    pub semaphore_name_max_length: PropDomain<i64>,
    pub persistence_max_qps: Prop<i64>,
    pub persistence_global_max_qps: Prop<i64>,
    /// `system.rateLimiterBypassCallerTypes` (Go `RateLimiterBypassCallerTypes`).
    pub rate_limiter_bypass_caller_types: Prop<Vec<serde_json::Value>>,
    /// `admin.HeaderForwardingRules` (read once at startup).
    pub header_forwarding_rules: Prop<Vec<serde_json::Value>>,
    pub shutdown_drain_duration: Prop<Duration>,
    pub enable_visibility_sampling: Prop<bool>,
    pub enable_read_from_closed_execution_v2: Prop<bool>,
    pub visibility_open_max_qps: PropDomain<i64>,
    pub visibility_closed_max_qps: PropDomain<i64>,
    pub max_auto_reset_points: PropDomain<i64>,
    pub max_decision_start_to_close_seconds: PropDomain<i64>,
    pub write_visibility_store_name: Prop<String>,
    pub emit_shard_diff_log: Prop<bool>,
    pub history_cache_initial_size: Prop<i64>,
    pub history_cache_max_size: Prop<i64>,
    pub execution_cache_max_byte_size: Prop<i64>,
    pub history_cache_ttl: Prop<Duration>,
    pub enable_size_based_history_execution_cache: Prop<bool>,
    pub events_cache_initial_count: Prop<i64>,
    pub events_cache_max_count: Prop<i64>,
    pub events_cache_max_size: Prop<i64>,
    pub events_cache_ttl: Prop<Duration>,
    pub events_cache_global_enable: Prop<bool>,
    pub events_cache_global_initial_count: Prop<i64>,
    pub events_cache_global_max_count: Prop<i64>,
    pub enable_size_based_history_event_cache: Prop<bool>,
    pub acquire_shard_interval: Prop<Duration>,
    pub acquire_shard_concurrency: Prop<i64>,
    pub standby_cluster_delay: Prop<Duration>,
    pub standby_task_missing_events_resend_delay: Prop<Duration>,
    pub standby_task_missing_events_discard_delay: Prop<Duration>,
    pub workflow_deletion_jitter_range: PropDomain<i64>,
    pub delete_history_event_context_timeout: Prop<i64>,
    pub task_process_rps: PropDomain<i64>,
    pub task_scheduler_type: Prop<i64>,
    pub task_scheduler_worker_count: Prop<i64>,
    pub task_scheduler_queue_size: Prop<i64>,
    pub task_scheduler_dispatcher_count: Prop<i64>,
    pub task_scheduler_round_robin_weights: Prop<Map>,
    pub task_scheduler_domain_round_robin_weights: PropDomain<Map>,
    pub task_scheduler_global_domain_rps: PropDomain<i64>,
    pub task_scheduler_enable_rate_limiter: Prop<bool>,
    pub task_scheduler_enable_rate_limiter_shadow_mode: PropDomain<bool>,
    pub task_critical_retry_count: Prop<i64>,
    pub active_task_redispatch_interval: Prop<Duration>,
    pub standby_task_redispatch_interval: Prop<Duration>,
    pub standby_task_re_replication_context_timeout: PropDomain<Duration>,
    pub enable_drop_stuck_task_by_domain_id: PropDomain<bool>,
    pub resurrection_check_min_delay: PropDomain<Duration>,
    pub enable_hierarchical_weighted_round_robin_task_scheduler: Prop<bool>,
    pub enable_task_list_aware_task_scheduler_by_domain: PropDomain<bool>,
    pub task_list_nice_value: PropDomainTaskList<i64>,
    pub enable_timer_queue_v2: PropShard<bool>,
    pub enable_transfer_queue_v2: PropShard<bool>,
    pub queue_max_pending_task_count: Prop<i64>,
    pub enable_timer_queue_v2_pending_task_count_alert: PropShard<bool>,
    pub enable_transfer_queue_v2_pending_task_count_alert: PropShard<bool>,
    pub queue_critical_pending_task_count: Prop<i64>,
    pub queue_max_virtual_queue_count: Prop<i64>,
    pub virtual_slice_force_append_interval: Prop<Duration>,
    pub queue_processor_enable_split: Prop<bool>,
    pub queue_processor_split_max_level: Prop<i64>,
    pub queue_processor_enable_random_split_by_domain_id: PropDomain<bool>,
    pub queue_processor_random_split_probability: Prop<f64>,
    pub queue_processor_enable_pending_task_split_by_domain_id: PropDomain<bool>,
    pub queue_processor_pending_task_split_threshold: Prop<Map>,
    pub queue_processor_enable_stuck_task_split_by_domain_id: PropDomain<bool>,
    pub queue_processor_stuck_task_split_threshold: Prop<Map>,
    pub queue_processor_split_look_ahead_duration_by_domain_id: PropDomain<Duration>,
    pub queue_processor_poll_backoff_interval: Prop<Duration>,
    pub queue_processor_poll_backoff_interval_jitter_coefficient: Prop<f64>,
    pub queue_processor_enable_persist_queue_states: Prop<bool>,
    pub queue_processor_enable_load_queue_states: Prop<bool>,
    pub queue_processor_enable_graceful_sync_shutdown: Prop<bool>,
    pub timer_task_batch_size: Prop<i64>,
    pub timer_task_delete_batch_size: Prop<i64>,
    pub timer_processor_get_failure_retry_count: Prop<i64>,
    pub timer_processor_complete_timer_failure_retry_count: Prop<i64>,
    pub timer_processor_update_ack_interval: Prop<Duration>,
    pub timer_processor_update_ack_interval_jitter_coefficient: Prop<f64>,
    pub timer_processor_complete_timer_interval: Prop<Duration>,
    pub timer_processor_failover_max_start_jitter_interval: Prop<Duration>,
    pub timer_processor_failover_max_poll_rps: Prop<i64>,
    pub timer_processor_max_poll_rps: Prop<i64>,
    pub timer_processor_max_poll_interval: Prop<Duration>,
    pub timer_processor_max_poll_interval_jitter_coefficient: Prop<f64>,
    pub timer_processor_split_queue_interval: Prop<Duration>,
    pub timer_processor_split_queue_interval_jitter_coefficient: Prop<f64>,
    pub timer_processor_max_redispatch_queue_size: Prop<i64>,
    pub timer_processor_max_time_shift: Prop<Duration>,
    pub timer_processor_history_archival_size_limit: Prop<i64>,
    pub timer_processor_archival_time_limit: Prop<Duration>,
    pub disable_timer_failover_queue: Prop<bool>,
    pub timer_processor_cached_queue_reader_mode: PropShard<String>,
    pub timer_processor_cache_max_size: Prop<i64>,
    pub timer_processor_cache_prefetch_trigger_window: Prop<Duration>,
    pub timer_processor_cache_time_eviction_window: Prop<Duration>,
    pub timer_processor_cache_min_prefetch_interval: Prop<Duration>,
    pub timer_processor_cached_queue_reader_shadow_sample_interval: Prop<Duration>,
    // VisibilityQueueProcessor settings (Go `history.visibility*`, queue category 4).
    pub enable_visibility_queue: PropShard<bool>,
    pub visibility_task_batch_size: Prop<i64>,
    pub visibility_task_delete_batch_size: Prop<i64>,
    pub visibility_processor_max_poll_rps: Prop<i64>,
    pub visibility_processor_max_poll_interval: Prop<Duration>,
    pub visibility_processor_max_poll_interval_jitter_coefficient: Prop<f64>,
    pub visibility_processor_update_ack_interval: Prop<Duration>,
    pub visibility_processor_update_ack_interval_jitter_coefficient: Prop<f64>,
    pub visibility_task_scheduler_worker_count: Prop<i64>,
    pub transfer_task_batch_size: Prop<i64>,
    pub transfer_task_delete_batch_size: Prop<i64>,
    pub transfer_processor_failover_max_start_jitter_interval: Prop<Duration>,
    pub transfer_processor_failover_max_poll_rps: Prop<i64>,
    pub transfer_processor_max_poll_rps: Prop<i64>,
    pub transfer_processor_complete_transfer_failure_retry_count: Prop<i64>,
    pub transfer_processor_max_poll_interval: Prop<Duration>,
    pub transfer_processor_max_poll_interval_jitter_coefficient: Prop<f64>,
    pub transfer_processor_split_queue_interval: Prop<Duration>,
    pub transfer_processor_split_queue_interval_jitter_coefficient: Prop<f64>,
    pub transfer_processor_update_ack_interval: Prop<Duration>,
    pub transfer_processor_update_ack_interval_jitter_coefficient: Prop<f64>,
    pub transfer_processor_complete_transfer_interval: Prop<Duration>,
    pub transfer_processor_max_redispatch_queue_size: Prop<i64>,
    pub transfer_processor_enable_validator: Prop<bool>,
    pub transfer_processor_validation_interval: Prop<Duration>,
    pub transfer_processor_visibility_archival_time_limit: Prop<Duration>,
    pub disable_transfer_failover_queue: Prop<bool>,
    pub transfer_processor_cached_queue_reader_mode: PropShard<String>,
    pub transfer_processor_cache_max_size: Prop<i64>,
    pub transfer_processor_cached_queue_reader_shadow_sample_interval: Prop<Duration>,
    pub replicator_task_delete_batch_size: Prop<i64>,
    pub replicator_read_task_max_retry_count: Prop<i64>,
    pub replicator_processor_fetch_tasks_batch_size: PropShard<i64>,
    pub replicator_processor_max_task_batch_size: PropShard<i64>,
    pub replicator_processor_min_task_batch_size: PropShard<i64>,
    pub replicator_processor_batch_size_step_count: PropShard<i64>,
    pub replicator_upper_latency: Prop<Duration>,
    pub replicator_cache_capacity: Prop<i64>,
    pub replicator_cache_max_size: Prop<i64>,
    pub replication_budget_manager_max_size_bytes: Prop<i64>,
    pub replication_budget_manager_max_size_count: Prop<i64>,
    pub replication_budget_manager_soft_cap_threshold: Prop<f64>,
    pub maximum_buffered_events_batch: Prop<i64>,
    pub maximum_signals_per_execution: PropDomain<i64>,
    pub shard_update_min_interval: Prop<Duration>,
    pub shard_sync_min_interval: Prop<Duration>,
    pub shard_sync_timer_jitter_coefficient: Prop<f64>,
    pub long_poll_expiration_interval: PropDomain<Duration>,
    pub event_encoding_type: PropDomain<String>,
    pub enable_parent_close_policy: PropDomain<bool>,
    pub enable_deterministic_child_workflow_request_id: PropDomain<bool>,
    pub enable_existing_child_workflow_run_handling: PropDomain<bool>,
    pub enable_child_workflow_stale_branch_replacement: PropDomain<bool>,
    pub num_parent_close_policy_system_workflows: Prop<i64>,
    pub enable_parent_close_policy_worker: Prop<bool>,
    pub parent_close_policy_threshold: PropDomain<i64>,
    pub parent_close_policy_batch_size: PropDomain<i64>,
    pub num_archive_system_workflows: Prop<i64>,
    pub archive_request_rps: Prop<i64>,
    pub archive_inline_history_rps: Prop<i64>,
    pub archive_inline_history_global_rps: Prop<i64>,
    pub archive_inline_visibility_rps: Prop<i64>,
    pub archive_inline_visibility_global_rps: Prop<i64>,
    pub allow_archiving_incomplete_history: Prop<bool>,
    pub transaction_size_limit: Prop<i64>,
    pub blob_size_limit_error: PropDomain<i64>,
    pub blob_size_limit_warn: PropDomain<i64>,
    pub history_size_limit_error: PropDomain<i64>,
    pub history_size_limit_warn: PropDomain<i64>,
    pub history_count_limit_error: PropDomain<i64>,
    pub history_count_limit_warn: PropDomain<i64>,
    pub pending_activities_count_limit_error: PropDomain<i64>,
    pub pending_activities_count_limit_warn: PropDomain<i64>,
    pub pending_activity_validation_enabled: Prop<bool>,
    pub throttled_log_rps: Prop<i64>,
    pub enable_sticky_query: PropDomain<bool>,
    pub enable_query_attribute_validation: Prop<bool>,
    pub valid_search_attributes: Prop<Map>,
    pub search_attributes_number_of_keys_limit: PropDomain<i64>,
    pub search_attributes_size_of_value_limit: PropDomain<i64>,
    pub search_attributes_total_size_limit: PropDomain<i64>,
    pub search_attributes_hidden_value_keys: Prop<Map>,
    pub sticky_ttl: PropDomain<Duration>,
    pub decision_heartbeat_timeout: PropDomain<Duration>,
    pub enable_distributed_semaphore: PropDomain<bool>,
    pub semaphore_acquire_default_wait_timeout: PropDomain<Duration>,
    pub semaphore_acquire_max_wait_timeout: PropDomain<Duration>,
    pub decision_retry_critical_attempts: Prop<i64>,
    pub decision_retry_max_attempts: PropDomain<i64>,
    pub enforce_decision_task_attempts: PropDomain<bool>,
    pub normal_decision_schedule_to_start_max_attempts: PropDomain<i64>,
    pub normal_decision_schedule_to_start_timeout: PropDomain<Duration>,
    pub replication_task_fetcher_parallelism: Prop<i64>,
    pub replication_task_fetcher_aggregation_interval: Prop<Duration>,
    pub replication_task_fetcher_timer_jitter_coefficient: Prop<f64>,
    pub replication_task_fetcher_error_retry_wait: Prop<Duration>,
    pub replication_task_fetcher_service_busy_wait: Prop<Duration>,
    pub replication_task_processor_error_retry_wait: PropShard<Duration>,
    pub replication_task_processor_error_retry_max_attempts: PropShard<i64>,
    pub replication_task_processor_error_second_retry_wait: PropShard<Duration>,
    pub replication_task_processor_error_second_retry_max_wait: PropShard<Duration>,
    pub replication_task_processor_error_second_retry_expiration: PropShard<Duration>,
    pub replication_task_processor_no_task_retry_wait: PropShard<Duration>,
    pub replication_task_processor_cleanup_interval: PropShard<Duration>,
    pub replication_task_processor_cleanup_jitter_coefficient: PropShard<f64>,
    pub replication_task_processor_start_wait: PropShard<Duration>,
    pub replication_task_processor_start_wait_jitter_coefficient: PropShard<f64>,
    pub replication_task_processor_host_qps: Prop<f64>,
    pub replication_task_processor_shard_qps: Prop<f64>,
    pub replication_task_generation_qps: Prop<f64>,
    pub enable_replication_task_generation: PropDomainIDWorkflowID<bool>,
    pub enable_record_workflow_execution_uninitialized: PropDomain<bool>,
    pub enable_cleanup_orphaned_history_branch_on_workflow_creation: PropDomain<bool>,
    pub replication_task_processor_latency_log_threshold: Prop<Duration>,
    pub workflow_id_external_rps: PropDomain<i64>,
    pub workflow_id_internal_rps: PropDomain<i64>,
    pub enable_consistent_query: Prop<bool>,
    pub enable_consistent_query_by_domain: PropDomain<bool>,
    pub enable_context_header_in_visibility: PropDomain<bool>,
    pub enable_cross_cluster_operations_for_domain: PropDomain<bool>,
    pub max_buffered_query_count: Prop<i64>,
    pub mutable_state_checksum_gen_probability: PropDomain<i64>,
    pub mutable_state_checksum_verify_probability: PropDomain<i64>,
    pub mutable_state_checksum_invalidate_before: Prop<f64>,
    pub enable_workflow_timer_task_cleanup: Prop<bool>,
    pub enable_corruption_auto_repair: PropDomain<bool>,
    pub corruption_repair_timeout: PropDomain<Duration>,
    pub require_checksum_match_after_rebuild_repair: PropDomain<bool>,
    pub enable_history_corruption_check: PropDomain<bool>,
    pub notify_failover_marker_interval: Prop<Duration>,
    pub notify_failover_marker_timer_jitter_coefficient: Prop<f64>,
    pub enable_graceful_failover: Prop<bool>,
    pub enable_activity_local_dispatch_by_domain: PropDomain<bool>,
    pub activity_max_schedule_to_start_timeout_for_retry: PropDomain<Duration>,
    pub enable_task_info_log_by_domain_id: PropDomain<bool>,
    pub enable_timer_debug_log_by_domain_id: PropDomain<bool>,
    pub sample_logging_rate: Prop<i64>,
    pub enable_shard_id_metrics: Prop<bool>,
    pub large_shard_history_size_metric_threshold: Prop<i64>,
    pub large_shard_history_event_metric_threshold: Prop<i64>,
    pub large_shard_history_blob_metric_threshold: Prop<i64>,
    pub enable_strong_idempotency: PropDomain<bool>,
    pub enable_strong_idempotency_sanity_check: PropDomain<bool>,
    pub global_ratelimiter_new_data_weight: Prop<f64>,
    pub global_ratelimiter_update_interval: Prop<Duration>,
    pub global_ratelimiter_decay_after: Prop<Duration>,
    pub global_ratelimiter_gc_after: Prop<Duration>,
    pub history_task_dlq_mode: PropDomain<String>,
    pub history_task_dlq_processor_interval: PropShard<Duration>,
    pub history_task_dlq_processor_failover_jitter_max_delay: Prop<Duration>,
    pub history_task_dlq_processor_enabled: Prop<bool>,
    pub history_task_dlq_processor_global_max_qps: Prop<i64>,
}

// @generated by memory/tools/gen_history_config.py from go/service/history/config/config.go; DO NOT EDIT BY HAND

impl Config {
    /// Port of `config.New` (dynamic property bindings with Go defaults).
    pub fn new(
        dc: &Collection,
        number_of_shards: i64,
        max_message_size: i64,
        is_advanced_vis_config_exist: bool,
        hostname: &str,
    ) -> Self {
        Self {
            number_of_shards,
            is_advanced_vis_config_exist,
            max_response_size: max_message_size,
            range_size_bits: 20, // 20 bits for sequencer, 2^20 sequence number for any range
            host_name: hostname.to_string(),
            enable_debug_mode: dc.prop::<bool>("system.enableDebugMode", false)(),
            rps: dc.prop::<i64>("history.rps", 3000i64),
            max_id_length_warn_limit: dc.prop::<i64>("limit.maxIDWarnLength", 128i64),
            domain_name_max_length: dc.prop_domain::<i64>("limit.domainNameLength", 1000i64),
            identity_max_length: dc.prop_domain::<i64>("limit.identityLength", 1000i64),
            workflow_id_max_length: dc.prop_domain::<i64>("limit.workflowIDLength", 1000i64),
            signal_name_max_length: dc.prop_domain::<i64>("limit.signalNameLength", 1000i64),
            workflow_type_max_length: dc.prop_domain::<i64>("limit.workflowTypeLength", 1000i64),
            request_id_max_length: dc.prop_domain::<i64>("limit.requestIDLength", 1000i64),
            task_list_name_max_length: dc.prop_domain::<i64>("limit.taskListNameLength", 1000i64),
            activity_id_max_length: dc.prop_domain::<i64>("limit.activityIDLength", 1000i64),
            activity_type_max_length: dc.prop_domain::<i64>("limit.activityTypeLength", 1000i64),
            marker_name_max_length: dc.prop_domain::<i64>("limit.markerNameLength", 1000i64),
            timer_id_max_length: dc.prop_domain::<i64>("limit.timerIDLength", 1000i64),
            semaphore_name_max_length: dc.prop_domain::<i64>("limit.semaphoreNameLength", 1000i64),
            persistence_max_qps: dc.prop::<i64>("history.persistenceMaxQPS", 9000i64),
            persistence_global_max_qps: dc.prop::<i64>("history.persistenceGlobalMaxQPS", 0i64),
            rate_limiter_bypass_caller_types: dc.prop::<Vec<serde_json::Value>>(
                "system.rateLimiterBypassCallerTypes",
                Vec::<serde_json::Value>::new(),
            ),
            header_forwarding_rules: dc.prop::<Vec<serde_json::Value>>(
                "admin.HeaderForwardingRules",
                vec![
                    serde_json::json!({"Add": true, "Match": ""}),
                    serde_json::json!({"Add": false, "Match": "^grpc-.*"}),
                ],
            ),
            shutdown_drain_duration: dc
                .prop::<Duration>("history.shutdownDrainDuration", Duration::from_nanos(0)),
            enable_visibility_sampling: dc.prop::<bool>("system.enableVisibilitySampling", false),
            enable_read_from_closed_execution_v2: dc
                .prop::<bool>("system.enableReadFromClosedExecutionV2", false),
            visibility_open_max_qps: dc
                .prop_domain::<i64>("history.historyVisibilityOpenMaxQPS", 300i64),
            visibility_closed_max_qps: dc
                .prop_domain::<i64>("history.historyVisibilityClosedMaxQPS", 300i64),
            max_auto_reset_points: dc
                .prop_domain::<i64>("history.historyMaxAutoResetPoints", 20i64),
            max_decision_start_to_close_seconds: dc
                .prop_domain::<i64>("system.maxDecisionStartToCloseSeconds", 240i64),
            write_visibility_store_name: dc.prop::<String>("system.writeVisibilityStoreName", "es"),
            emit_shard_diff_log: dc.prop::<bool>("history.emitShardDiffLog", false),
            history_cache_initial_size: dc.prop::<i64>("history.cacheInitialSize", 128i64),
            history_cache_max_size: dc.prop::<i64>("history.cacheMaxSize", 512i64),
            execution_cache_max_byte_size: dc
                .prop::<i64>("history.executionCacheMaxByteSize", 0i64),
            history_cache_ttl: dc
                .prop::<Duration>("history.cacheTTL", Duration::from_nanos(3_600_000_000_000)),
            enable_size_based_history_execution_cache: dc
                .prop::<bool>("history.enableSizeBasedHistoryExecutionCache", false),
            events_cache_initial_count: dc.prop::<i64>("history.eventsCacheInitialSize", 128i64),
            events_cache_max_count: dc.prop::<i64>("history.eventsCacheMaxSize", 512i64),
            events_cache_max_size: dc.prop::<i64>("history.eventsCacheMaxSizeInBytes", 0i64),
            events_cache_ttl: dc.prop::<Duration>(
                "history.eventsCacheTTL",
                Duration::from_nanos(3_600_000_000_000),
            ),
            events_cache_global_enable: dc.prop::<bool>("history.eventsCacheGlobalEnable", false),
            events_cache_global_initial_count: dc
                .prop::<i64>("history.eventsCacheGlobalInitialSize", 4096i64),
            events_cache_global_max_count: dc
                .prop::<i64>("history.eventsCacheGlobalMaxSize", 131072i64),
            enable_size_based_history_event_cache: dc
                .prop::<bool>("history.enableSizeBasedHistoryEventCache", false),
            acquire_shard_interval: dc.prop::<Duration>(
                "history.acquireShardInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            acquire_shard_concurrency: dc.prop::<i64>("history.acquireShardConcurrency", 1i64),
            standby_cluster_delay: dc.prop::<Duration>(
                "history.standbyClusterDelay",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            standby_task_missing_events_resend_delay: dc.prop::<Duration>(
                "history.standbyTaskMissingEventsResendDelay",
                Duration::from_nanos(60_000_000_000 * 15),
            ),
            standby_task_missing_events_discard_delay: dc.prop::<Duration>(
                "history.standbyTaskMissingEventsDiscardDelay",
                Duration::from_nanos(60_000_000_000 * 25),
            ),
            workflow_deletion_jitter_range: dc
                .prop_domain::<i64>("system.workflowDeletionJitterRange", 60i64),
            delete_history_event_context_timeout: dc
                .prop::<i64>("system.deleteHistoryEventContextTimeout", 30i64),
            task_process_rps: dc.prop_domain::<i64>("history.taskProcessRPS", 1000i64),
            task_scheduler_type: dc.prop::<i64>("history.taskSchedulerType", 2i64),
            task_scheduler_worker_count: dc.prop::<i64>("history.taskSchedulerWorkerCount", 200i64),
            task_scheduler_queue_size: dc.prop::<i64>("history.taskSchedulerQueueSize", 10000i64),
            task_scheduler_dispatcher_count: dc
                .prop::<i64>("history.taskSchedulerDispatcherCount", 1i64),
            task_scheduler_round_robin_weights: dc.prop::<Map>(
                "history.taskSchedulerRoundRobinWeight",
                int_map(&[(1, 500), (9, 20), (17, 5)]),
            ),
            task_scheduler_domain_round_robin_weights: dc.prop_domain::<Map>(
                "history.taskSchedulerDomainRoundRobinWeight",
                int_map(&[(1, 500), (9, 20), (17, 5)]),
            ),
            task_scheduler_global_domain_rps: dc
                .prop_domain::<i64>("history.taskSchedulerGlobalDomainRPS", 1000i64),
            task_scheduler_enable_rate_limiter: dc
                .prop::<bool>("history.taskSchedulerEnableRateLimiter", false),
            task_scheduler_enable_rate_limiter_shadow_mode: dc
                .prop_domain::<bool>("history.taskSchedulerEnableRateLimiterShadowMode", true),
            task_critical_retry_count: dc.prop::<i64>("history.taskCriticalRetryCount", 50i64),
            active_task_redispatch_interval: dc.prop::<Duration>(
                "history.activeTaskRedispatchInterval",
                Duration::from_nanos(1_000_000_000 * 5),
            ),
            standby_task_redispatch_interval: dc.prop::<Duration>(
                "history.standbyTaskRedispatchInterval",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            standby_task_re_replication_context_timeout: dc.prop_domain_id::<Duration>(
                "history.standbyTaskReReplicationContextTimeout",
                Duration::from_nanos(60_000_000_000 * 3),
            ),
            enable_drop_stuck_task_by_domain_id: dc
                .prop_domain_id::<bool>("history.DropStuckTaskByDomain", false),
            resurrection_check_min_delay: dc.prop_domain::<Duration>(
                "history.resurrectionCheckMinDelay",
                Duration::from_nanos(3_600_000_000_000 * 24),
            ),
            enable_hierarchical_weighted_round_robin_task_scheduler: dc.prop::<bool>(
                "history.enableHierarchicalWeightedRoundRobinTaskScheduler",
                true,
            ),
            enable_task_list_aware_task_scheduler_by_domain: dc
                .prop_domain::<bool>("history.enableTaskListAwareTaskSchedulerByDomain", false),
            task_list_nice_value: dc
                .prop_domain_task_list::<i64>("history.taskListNiceValue", 0i64),
            enable_timer_queue_v2: dc.prop_shard::<bool>("history.enableTimerQueueV2", true),
            enable_transfer_queue_v2: dc.prop_shard::<bool>("history.enableTransferQueueV2", true),
            queue_max_pending_task_count: dc
                .prop::<i64>("history.queueMaxPendingTaskCount", 10000i64),
            enable_timer_queue_v2_pending_task_count_alert: dc
                .prop_shard::<bool>("history.enableTimerQueueV2PendingTaskCountAlert", false),
            enable_transfer_queue_v2_pending_task_count_alert: dc
                .prop_shard::<bool>("history.enableTransferQueueV2PendingTaskCountAlert", false),
            queue_critical_pending_task_count: dc
                .prop::<i64>("history.queueCriticalPendingTaskCount", 9000i64),
            queue_max_virtual_queue_count: dc
                .prop::<i64>("history.queueMaxVirtualQueueCount", 2i64),
            virtual_slice_force_append_interval: dc.prop::<Duration>(
                "history.virtualSliceForceAppendInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            queue_processor_enable_split: dc
                .prop::<bool>("history.queueProcessorEnableSplit", false),
            queue_processor_split_max_level: dc
                .prop::<i64>("history.queueProcessorSplitMaxLevel", 2i64),
            queue_processor_enable_random_split_by_domain_id: dc
                .prop_domain_id::<bool>("history.queueProcessorEnableRandomSplitByDomainID", false),
            queue_processor_random_split_probability: dc
                .prop::<f64>("history.queueProcessorRandomSplitProbability", 0.01),
            queue_processor_enable_pending_task_split_by_domain_id: dc.prop_domain_id::<bool>(
                "history.queueProcessorEnablePendingTaskSplitByDomainID",
                false,
            ),
            queue_processor_pending_task_split_threshold: dc.prop::<Map>(
                "history.queueProcessorPendingTaskSplitThreshold",
                int_map(&[(0, 1000), (1, 10000)]),
            ),
            queue_processor_enable_stuck_task_split_by_domain_id: dc.prop_domain_id::<bool>(
                "history.queueProcessorEnableStuckTaskSplitByDomainID",
                false,
            ),
            queue_processor_stuck_task_split_threshold: dc.prop::<Map>(
                "history.queueProcessorStuckTaskSplitThreshold",
                int_map(&[(0, 100), (1, 10000)]),
            ),
            queue_processor_split_look_ahead_duration_by_domain_id: dc.prop_domain_id::<Duration>(
                "history.queueProcessorSplitLookAheadDurationByDomainID",
                Duration::from_nanos(60_000_000_000 * 20),
            ),
            queue_processor_poll_backoff_interval: dc.prop::<Duration>(
                "history.queueProcessorPollBackoffInterval",
                Duration::from_nanos(1_000_000_000 * 5),
            ),
            queue_processor_poll_backoff_interval_jitter_coefficient: dc.prop::<f64>(
                "history.queueProcessorPollBackoffIntervalJitterCoefficient",
                0.15,
            ),
            queue_processor_enable_persist_queue_states: dc
                .prop::<bool>("history.queueProcessorEnablePersistQueueStates", true),
            queue_processor_enable_load_queue_states: dc
                .prop::<bool>("history.queueProcessorEnableLoadQueueStates", true),
            queue_processor_enable_graceful_sync_shutdown: dc
                .prop::<bool>("history.queueProcessorEnableGracefulSyncShutdown", false),
            timer_task_batch_size: dc.prop::<i64>("history.timerTaskBatchSize", 100i64),
            timer_task_delete_batch_size: dc
                .prop::<i64>("history.timerTaskDeleteBatchSize", 4000i64),
            timer_processor_get_failure_retry_count: dc
                .prop::<i64>("history.timerProcessorGetFailureRetryCount", 5i64),
            timer_processor_complete_timer_failure_retry_count: dc.prop::<i64>(
                "history.timerProcessorCompleteTimerFailureRetryCount",
                10i64,
            ),
            timer_processor_update_ack_interval: dc.prop::<Duration>(
                "history.timerProcessorUpdateAckInterval",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            timer_processor_update_ack_interval_jitter_coefficient: dc.prop::<f64>(
                "history.timerProcessorUpdateAckIntervalJitterCoefficient",
                0.15,
            ),
            timer_processor_complete_timer_interval: dc.prop::<Duration>(
                "history.timerProcessorCompleteTimerInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            timer_processor_failover_max_start_jitter_interval: dc.prop::<Duration>(
                "history.timerProcessorFailoverMaxStartJitterInterval",
                Duration::from_nanos(0),
            ),
            timer_processor_failover_max_poll_rps: dc
                .prop::<i64>("history.timerProcessorFailoverMaxPollRPS", 1i64),
            timer_processor_max_poll_rps: dc.prop::<i64>("history.timerProcessorMaxPollRPS", 20i64),
            timer_processor_max_poll_interval: dc.prop::<Duration>(
                "history.timerProcessorMaxPollInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            timer_processor_max_poll_interval_jitter_coefficient: dc.prop::<f64>(
                "history.timerProcessorMaxPollIntervalJitterCoefficient",
                0.15,
            ),
            timer_processor_split_queue_interval: dc.prop::<Duration>(
                "history.timerProcessorSplitQueueInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            timer_processor_split_queue_interval_jitter_coefficient: dc.prop::<f64>(
                "history.timerProcessorSplitQueueIntervalJitterCoefficient",
                0.15,
            ),
            timer_processor_max_redispatch_queue_size: dc
                .prop::<i64>("history.timerProcessorMaxRedispatchQueueSize", 10000i64),
            timer_processor_max_time_shift: dc.prop::<Duration>(
                "history.timerProcessorMaxTimeShift",
                Duration::from_nanos(1_000_000_000),
            ),
            timer_processor_history_archival_size_limit: dc.prop::<i64>(
                "history.timerProcessorHistoryArchivalSizeLimit",
                500 * 1024i64,
            ),
            timer_processor_archival_time_limit: dc.prop::<Duration>(
                "history.timerProcessorArchivalTimeLimit",
                Duration::from_nanos(1_000_000_000 * 2),
            ),
            disable_timer_failover_queue: dc
                .prop::<bool>("history.disableTimerFailoverQueue", false),
            timer_processor_cached_queue_reader_mode: dc
                .prop_shard::<String>("history.timerProcessorCachedQueueReaderMode", "enabled"),
            timer_processor_cache_max_size: dc
                .prop::<i64>("history.timerProcessorCacheMaxSize", 1000i64),
            timer_processor_cache_prefetch_trigger_window: dc.prop::<Duration>(
                "history.timerProcessorCachePrefetchTriggerWindow",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            timer_processor_cache_time_eviction_window: dc.prop::<Duration>(
                "history.timerProcessorCacheTimeEvictionWindow",
                Duration::from_nanos(1_000_000_000 * 10),
            ),
            timer_processor_cache_min_prefetch_interval: dc.prop::<Duration>(
                "history.timerProcessorCacheMinPrefetchInterval",
                Duration::from_nanos(1_000_000_000),
            ),
            timer_processor_cached_queue_reader_shadow_sample_interval: dc.prop::<Duration>(
                "history.timerProcessorCachedQueueReaderShadowSampleInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            enable_visibility_queue: dc.prop_shard::<bool>("history.enableVisibilityQueue", false),
            visibility_task_batch_size: dc.prop::<i64>("history.visibilityTaskBatchSize", 100i64),
            visibility_task_delete_batch_size: dc
                .prop::<i64>("history.visibilityTaskDeleteBatchSize", 4000i64),
            visibility_processor_max_poll_rps: dc
                .prop::<i64>("history.visibilityProcessorMaxPollRPS", 20i64),
            visibility_processor_max_poll_interval: dc.prop::<Duration>(
                "history.visibilityProcessorMaxPollInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            visibility_processor_max_poll_interval_jitter_coefficient: dc.prop::<f64>(
                "history.visibilityProcessorMaxPollIntervalJitterCoefficient",
                0.15,
            ),
            visibility_processor_update_ack_interval: dc.prop::<Duration>(
                "history.visibilityProcessorUpdateAckInterval",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            visibility_processor_update_ack_interval_jitter_coefficient: dc.prop::<f64>(
                "history.visibilityProcessorUpdateAckIntervalJitterCoefficient",
                0.15,
            ),
            visibility_task_scheduler_worker_count: dc
                .prop::<i64>("history.visibilityTaskSchedulerWorkerCount", 50i64),
            transfer_task_batch_size: dc.prop::<i64>("history.transferTaskBatchSize", 100i64),
            transfer_task_delete_batch_size: dc
                .prop::<i64>("history.transferTaskDeleteBatchSize", 4000i64),
            transfer_processor_failover_max_start_jitter_interval: dc.prop::<Duration>(
                "history.transferProcessorFailoverMaxStartJitterInterval",
                Duration::from_nanos(0),
            ),
            transfer_processor_failover_max_poll_rps: dc
                .prop::<i64>("history.transferProcessorFailoverMaxPollRPS", 1i64),
            transfer_processor_max_poll_rps: dc
                .prop::<i64>("history.transferProcessorMaxPollRPS", 20i64),
            transfer_processor_complete_transfer_failure_retry_count: dc.prop::<i64>(
                "history.transferProcessorCompleteTransferFailureRetryCount",
                10i64,
            ),
            transfer_processor_max_poll_interval: dc.prop::<Duration>(
                "history.transferProcessorMaxPollInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            transfer_processor_max_poll_interval_jitter_coefficient: dc.prop::<f64>(
                "history.transferProcessorMaxPollIntervalJitterCoefficient",
                0.15,
            ),
            transfer_processor_split_queue_interval: dc.prop::<Duration>(
                "history.transferProcessorSplitQueueInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            transfer_processor_split_queue_interval_jitter_coefficient: dc.prop::<f64>(
                "history.transferProcessorSplitQueueIntervalJitterCoefficient",
                0.15,
            ),
            transfer_processor_update_ack_interval: dc.prop::<Duration>(
                "history.transferProcessorUpdateAckInterval",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            transfer_processor_update_ack_interval_jitter_coefficient: dc.prop::<f64>(
                "history.transferProcessorUpdateAckIntervalJitterCoefficient",
                0.15,
            ),
            transfer_processor_complete_transfer_interval: dc.prop::<Duration>(
                "history.transferProcessorCompleteTransferInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            transfer_processor_max_redispatch_queue_size: dc
                .prop::<i64>("history.transferProcessorMaxRedispatchQueueSize", 10000i64),
            transfer_processor_enable_validator: dc
                .prop::<bool>("history.transferProcessorEnableValidator", false),
            transfer_processor_validation_interval: dc.prop::<Duration>(
                "history.transferProcessorValidationInterval",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            transfer_processor_visibility_archival_time_limit: dc.prop::<Duration>(
                "history.transferProcessorVisibilityArchivalTimeLimit",
                Duration::from_nanos(1_000_000 * 400),
            ),
            disable_transfer_failover_queue: dc
                .prop::<bool>("history.disableTransferFailoverQueue", false),
            transfer_processor_cached_queue_reader_mode: dc
                .prop_shard::<String>("history.transferProcessorCachedQueueReaderMode", "enabled"),
            transfer_processor_cache_max_size: dc
                .prop::<i64>("history.transferProcessorCacheMaxSize", 1000i64),
            transfer_processor_cached_queue_reader_shadow_sample_interval: dc.prop::<Duration>(
                "history.transferProcessorCachedQueueReaderShadowSampleInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            replicator_task_delete_batch_size: dc
                .prop::<i64>("history.replicatorTaskDeleteBatchSize", 4000i64),
            replicator_read_task_max_retry_count: dc
                .prop::<i64>("history.replicatorReadTaskMaxRetryCount", 3i64),
            replicator_processor_fetch_tasks_batch_size: dc
                .prop_shard::<i64>("history.replicatorTaskBatchSize", 25i64),
            replicator_processor_max_task_batch_size: dc
                .prop_shard::<i64>("history.replicatorMaxTaskBatchSize", 1000i64),
            replicator_processor_min_task_batch_size: dc
                .prop_shard::<i64>("history.replicatorMinTaskBatchSize", 1i64),
            replicator_processor_batch_size_step_count: dc
                .prop_shard::<i64>("history.replicatorTaskBatchStepCount", 10i64),
            replicator_upper_latency: dc.prop::<Duration>(
                "history.replicatorUpperLatency",
                Duration::from_nanos(1_000_000_000 * 40),
            ),
            replicator_cache_capacity: dc.prop::<i64>("history.replicatorCacheCapacity", 0i64),
            replicator_cache_max_size: dc.prop::<i64>("history.replicatorCacheMaxSize", 0i64),
            replication_budget_manager_max_size_bytes: dc
                .prop::<i64>("history.replicationBudgetManagerMaxSizeBytes", 0i64),
            replication_budget_manager_max_size_count: dc
                .prop::<i64>("history.replicationBudgetManagerMaxSizeCount", 0i64),
            replication_budget_manager_soft_cap_threshold: dc
                .prop::<f64>("history.replicationBudgetManagerSoftCapThreshold", 1.0),
            maximum_buffered_events_batch: dc
                .prop::<i64>("history.maximumBufferedEventsBatch", 100i64),
            maximum_signals_per_execution: dc
                .prop_domain::<i64>("history.maximumSignalsPerExecution", 10000i64),
            shard_update_min_interval: dc.prop::<Duration>(
                "history.shardUpdateMinInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            shard_sync_min_interval: dc.prop::<Duration>(
                "history.shardSyncMinInterval",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            shard_sync_timer_jitter_coefficient: dc.prop::<f64>(
                "history.transferProcessorMaxPollIntervalJitterCoefficient",
                0.15,
            ),
            long_poll_expiration_interval: dc.prop_domain::<Duration>(
                "history.longPollExpirationInterval",
                Duration::from_nanos(1_000_000_000 * 20),
            ),
            event_encoding_type: dc
                .prop_domain::<String>("history.defaultEventEncoding", "thriftrw"),
            enable_parent_close_policy: dc
                .prop_domain::<bool>("history.enableParentClosePolicy", true),
            enable_deterministic_child_workflow_request_id: dc.prop_domain::<bool>(
                "history.enableDeterministicChildWorkflowRequestID",
                false,
            ),
            enable_existing_child_workflow_run_handling: dc.prop_domain::<bool>(
                "history.enableExistingChildWorkflowRunHandling",
                false,
            ),
            enable_child_workflow_stale_branch_replacement: dc.prop_domain::<bool>(
                "history.enableChildWorkflowStaleBranchReplacement",
                false,
            ),
            num_parent_close_policy_system_workflows: dc
                .prop::<i64>("history.numParentClosePolicySystemWorkflows", 10i64),
            enable_parent_close_policy_worker: dc
                .prop::<bool>("system.enableParentClosePolicyWorker", true),
            parent_close_policy_threshold: dc
                .prop_domain::<i64>("history.parentClosePolicyThreshold", 10i64),
            parent_close_policy_batch_size: dc
                .prop_domain::<i64>("history.parentClosePolicyBatchSize", 200i64),
            num_archive_system_workflows: dc
                .prop::<i64>("history.numArchiveSystemWorkflows", 1000i64),
            archive_request_rps: dc.prop::<i64>("history.archiveRequestRPS", 300i64),
            archive_inline_history_rps: dc.prop::<i64>("history.archiveInlineHistoryRPS", 1000i64),
            archive_inline_history_global_rps: dc
                .prop::<i64>("history.archiveInlineHistoryGlobalRPS", 10000i64),
            archive_inline_visibility_rps: dc
                .prop::<i64>("history.archiveInlineVisibilityRPS", 1000i64),
            archive_inline_visibility_global_rps: dc
                .prop::<i64>("history.archiveInlineVisibilityGlobalRPS", 10000i64),
            allow_archiving_incomplete_history: dc
                .prop::<bool>("worker.AllowArchivingIncompleteHistory", false),
            transaction_size_limit: dc.prop::<i64>("system.transactionSizeLimit", 14680064i64),
            blob_size_limit_error: dc
                .prop_domain::<i64>("limit.blobSize.error", 2 * 1024 * 1024i64),
            blob_size_limit_warn: dc.prop_domain::<i64>("limit.blobSize.warn", 256 * 1024i64),
            history_size_limit_error: dc
                .prop_domain::<i64>("limit.historySize.error", 200 * 1024 * 1024i64),
            history_size_limit_warn: dc
                .prop_domain::<i64>("limit.historySize.warn", 50 * 1024 * 1024i64),
            history_count_limit_error: dc
                .prop_domain::<i64>("limit.historyCount.error", 200 * 1024i64),
            history_count_limit_warn: dc
                .prop_domain::<i64>("limit.historyCount.warn", 50 * 1024i64),
            pending_activities_count_limit_error: dc
                .prop_domain::<i64>("limit.pendingActivityCount.error", 1024i64),
            pending_activities_count_limit_warn: dc
                .prop_domain::<i64>("limit.pendingActivityCount.warn", 512i64),
            pending_activity_validation_enabled: dc
                .prop::<bool>("limit.pendingActivityCount.enabled", false),
            throttled_log_rps: dc.prop::<i64>("history.throttledLogRPS", 4i64),
            enable_sticky_query: dc.prop_domain::<bool>("system.enableStickyQuery", true),
            enable_query_attribute_validation: dc
                .prop::<bool>("frontend.enableQueryAttributeValidation", true),
            valid_search_attributes: dc
                .prop::<Map>("frontend.validSearchAttributes", default_indexed_keys_map()),
            search_attributes_number_of_keys_limit: dc
                .prop_domain::<i64>("frontend.searchAttributesNumberOfKeysLimit", 100i64),
            search_attributes_size_of_value_limit: dc
                .prop_domain::<i64>("frontend.searchAttributesSizeOfValueLimit", 2048i64),
            search_attributes_total_size_limit: dc
                .prop_domain::<i64>("frontend.searchAttributesTotalSizeLimit", 40 * 1024i64),
            search_attributes_hidden_value_keys: dc
                .prop::<Map>("frontend.searchAttributesHiddenValueKeys", Map::new()),
            sticky_ttl: dc.prop_domain::<Duration>(
                "history.stickyTTL",
                Duration::from_nanos(3_600_000_000_000 * 24 * 365),
            ),
            decision_heartbeat_timeout: dc.prop_domain::<Duration>(
                "history.decisionHeartbeatTimeout",
                Duration::from_nanos(60_000_000_000 * 30),
            ),
            enable_distributed_semaphore: dc
                .prop_domain::<bool>("system.enableDistributedSemaphore", false),
            semaphore_acquire_default_wait_timeout: dc.prop_domain::<Duration>(
                "history.semaphoreAcquireDefaultWaitTimeout",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            semaphore_acquire_max_wait_timeout: dc.prop_domain::<Duration>(
                "history.semaphoreAcquireMaxWaitTimeout",
                Duration::from_secs(86_400),
            ),
            decision_retry_critical_attempts: dc
                .prop::<i64>("history.decisionRetryCriticalAttempts", 10i64),
            decision_retry_max_attempts: dc
                .prop_domain::<i64>("history.decisionRetryMaxAttempts", 1000i64),
            enforce_decision_task_attempts: dc
                .prop_domain::<bool>("history.enforceDecisionTaskAttempts", false),
            normal_decision_schedule_to_start_max_attempts: dc
                .prop_domain::<i64>("history.normalDecisionScheduleToStartMaxAttempts", 0i64),
            normal_decision_schedule_to_start_timeout: dc.prop_domain::<Duration>(
                "history.normalDecisionScheduleToStartTimeout",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            replication_task_fetcher_parallelism: dc
                .prop::<i64>("history.ReplicationTaskFetcherParallelism", 1i64),
            replication_task_fetcher_aggregation_interval: dc.prop::<Duration>(
                "history.ReplicationTaskFetcherAggregationInterval",
                Duration::from_nanos(1_000_000_000 * 2),
            ),
            replication_task_fetcher_timer_jitter_coefficient: dc
                .prop::<f64>("history.ReplicationTaskFetcherTimerJitterCoefficient", 0.15),
            replication_task_fetcher_error_retry_wait: dc.prop::<Duration>(
                "history.ReplicationTaskFetcherErrorRetryWait",
                Duration::from_nanos(1_000_000_000),
            ),
            replication_task_fetcher_service_busy_wait: dc.prop::<Duration>(
                "history.ReplicationTaskFetcherServiceBusyWait",
                Duration::from_nanos(60_000_000_000),
            ),
            replication_task_processor_error_retry_wait: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorErrorRetryWait",
                Duration::from_nanos(1_000_000 * 50),
            ),
            replication_task_processor_error_retry_max_attempts: dc.prop_shard::<i64>(
                "history.ReplicationTaskProcessorErrorRetryMaxAttempts",
                10i64,
            ),
            replication_task_processor_error_second_retry_wait: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorErrorSecondRetryWait",
                Duration::from_nanos(1_000_000_000 * 5),
            ),
            replication_task_processor_error_second_retry_max_wait: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorErrorSecondRetryMaxWait",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            replication_task_processor_error_second_retry_expiration: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorErrorSecondRetryExpiration",
                Duration::from_nanos(60_000_000_000 * 5),
            ),
            replication_task_processor_no_task_retry_wait: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorNoTaskInitialWait",
                Duration::from_nanos(1_000_000_000 * 2),
            ),
            replication_task_processor_cleanup_interval: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorCleanupInterval",
                Duration::from_nanos(60_000_000_000),
            ),
            replication_task_processor_cleanup_jitter_coefficient: dc.prop_shard::<f64>(
                "history.ReplicationTaskProcessorCleanupJitterCoefficient",
                0.15,
            ),
            replication_task_processor_start_wait: dc.prop_shard::<Duration>(
                "history.ReplicationTaskProcessorStartWait",
                Duration::from_nanos(0),
            ),
            replication_task_processor_start_wait_jitter_coefficient: dc.prop_shard::<f64>(
                "history.ReplicationTaskProcessorStartWaitJitterCoefficient",
                0.9,
            ),
            replication_task_processor_host_qps: dc
                .prop::<f64>("history.ReplicationTaskProcessorHostQPS", 1500.0),
            replication_task_processor_shard_qps: dc
                .prop::<f64>("history.ReplicationTaskProcessorShardQPS", 5.0),
            replication_task_generation_qps: dc
                .prop::<f64>("history.ReplicationTaskGenerationQPS", 100.0),
            enable_replication_task_generation: dc.prop_domain_id_workflow_id::<bool>(
                "history.enableReplicationTaskGeneration",
                true,
            ),
            enable_record_workflow_execution_uninitialized: dc
                .prop_domain::<bool>("history.enableRecordWorkflowExecutionUninitialized", false),
            enable_cleanup_orphaned_history_branch_on_workflow_creation: dc.prop_domain::<bool>(
                "history.enableCleanupOrphanedHistoryBranchOnWorkflowCreation",
                true,
            ),
            replication_task_processor_latency_log_threshold: dc.prop::<Duration>(
                "history.ReplicationTaskProcessorLatencyLogThreshold",
                Duration::from_nanos(0),
            ),
            workflow_id_external_rps: dc
                .prop_domain::<i64>("history.workflowIDExternalRPS", i32::MAX as i64),
            workflow_id_internal_rps: dc
                .prop_domain::<i64>("history.workflowIDInternalRPS", i32::MAX as i64),
            enable_consistent_query: dc.prop::<bool>("history.EnableConsistentQuery", true),
            enable_consistent_query_by_domain: dc
                .prop_domain::<bool>("history.EnableConsistentQueryByDomain", false),
            enable_context_header_in_visibility: dc
                .prop_domain::<bool>("history.enableContextHeaderInVisibility", false),
            enable_cross_cluster_operations_for_domain: dc
                .prop_domain::<bool>("history.enableCrossClusterOperations", false),
            max_buffered_query_count: dc.prop::<i64>("history.MaxBufferedQueryCount", 1i64),
            mutable_state_checksum_gen_probability: dc
                .prop_domain::<i64>("history.mutableStateChecksumGenProbability", 0i64),
            mutable_state_checksum_verify_probability: dc
                .prop_domain::<i64>("history.mutableStateChecksumVerifyProbability", 0i64),
            mutable_state_checksum_invalidate_before: dc
                .prop::<f64>("history.mutableStateChecksumInvalidateBefore", 0.0),
            enable_workflow_timer_task_cleanup: dc
                .prop::<bool>("system.enableWorkflowTimerTaskCleanup", false),
            enable_corruption_auto_repair: dc
                .prop_domain::<bool>("history.enableCorruptionAutoRepair", false),
            corruption_repair_timeout: dc.prop_domain::<Duration>(
                "history.corruptionRepairTimeout",
                Duration::from_nanos(1_000_000_000 * 30),
            ),
            require_checksum_match_after_rebuild_repair: dc
                .prop_domain::<bool>("history.requireChecksumMatchAfterRebuildRepair", true),
            enable_history_corruption_check: dc
                .prop_domain::<bool>("history.enableHistoryCorruptionCheck", false),
            notify_failover_marker_interval: dc.prop::<Duration>(
                "history.NotifyFailoverMarkerInterval",
                Duration::from_nanos(1_000_000_000 * 5),
            ),
            notify_failover_marker_timer_jitter_coefficient: dc
                .prop::<f64>("history.NotifyFailoverMarkerTimerJitterCoefficient", 0.15),
            enable_graceful_failover: dc.prop::<bool>("system.enableGracefulFailover", true),
            enable_activity_local_dispatch_by_domain: dc
                .prop_domain::<bool>("history.enableActivityLocalDispatchByDomain", true),
            activity_max_schedule_to_start_timeout_for_retry: dc.prop_domain::<Duration>(
                "history.activityMaxScheduleToStartTimeoutForRetry",
                Duration::from_nanos(60_000_000_000 * 30),
            ),
            enable_task_info_log_by_domain_id: dc
                .prop_domain_id::<bool>("history.enableTaskInfoLogByDomainID", false),
            enable_timer_debug_log_by_domain_id: dc
                .prop_domain_id::<bool>("history.enableTimerDebugLogByDomainID", false),
            sample_logging_rate: dc.prop::<i64>("system.sampleLoggingRate", 100i64),
            enable_shard_id_metrics: dc.prop::<bool>("system.enableShardIDMetrics", true),
            large_shard_history_size_metric_threshold: dc
                .prop::<i64>("system.largeShardHistorySizeMetricThreshold", 10485760i64),
            large_shard_history_event_metric_threshold: dc
                .prop::<i64>("system.largeShardHistoryEventMetricThreshold", 50 * 1024i64),
            large_shard_history_blob_metric_threshold: dc
                .prop::<i64>("system.largeShardHistoryBlobMetricThreshold", 262144i64),
            enable_strong_idempotency: dc
                .prop_domain::<bool>("history.enableStrongIdempotency", false),
            enable_strong_idempotency_sanity_check: dc
                .prop_domain::<bool>("history.enableStrongIdempotencySanityCheck", false),
            global_ratelimiter_new_data_weight: dc
                .prop::<f64>("history.globalRatelimiterNewDataWeight", 0.5),
            global_ratelimiter_update_interval: dc.prop::<Duration>(
                "frontend.globalRatelimiterUpdateInterval",
                Duration::from_nanos(3 * 1_000_000_000),
            ),
            global_ratelimiter_decay_after: dc.prop::<Duration>(
                "history.globalRatelimiterDecayAfter",
                Duration::from_nanos(6 * 1_000_000_000),
            ),
            global_ratelimiter_gc_after: dc.prop::<Duration>(
                "history.globalRatelimiterGCAfter",
                Duration::from_nanos(30 * 1_000_000_000),
            ),
            history_task_dlq_mode: dc
                .prop_domain::<String>("history.historyTaskDLQMode", "disabled"),
            history_task_dlq_processor_interval: dc.prop_shard::<Duration>(
                "history.historyTaskDLQProcessorInterval",
                Duration::from_nanos(60_000_000_000 * 30),
            ),
            history_task_dlq_processor_failover_jitter_max_delay: dc.prop::<Duration>(
                "history.historyTaskDLQProcessorFailoverJitterMaxDelay",
                Duration::from_nanos(60_000_000_000),
            ),
            history_task_dlq_processor_enabled: dc
                .prop::<bool>("history.historyTaskDLQProcessorEnabled", false),
            history_task_dlq_processor_global_max_qps: dc
                .prop::<i64>("history.historyTaskDLQProcessorGlobalMaxQPS", 1000i64),
        }
    }
}

impl Config {
    /// Go `NewForTest`.
    pub fn new_for_test() -> Self {
        Self::new_for_test_by_shard_number(1)
    }

    /// Go `NewForTestByShardNumber`.
    pub fn new_for_test_by_shard_number(shard_number: i64) -> Self {
        let inmem = Arc::new(InMemoryClient::new());
        let set = |k: &str, v: Value| inmem.update_value(k, v);
        set("history.longPollExpirationInterval", Value::from("10s"));
        set("history.EnableConsistentQueryByDomain", Value::from(true));
        set(
            "history.ReplicationTaskProcessorHostQPS",
            Value::from(10000.0),
        );
        set(
            "history.ReplicationTaskProcessorCleanupInterval",
            Value::from("20ms"),
        );
        set("history.replicatorTaskDeleteBatchSize", Value::from(50));
        set("history.shardSyncMinInterval", Value::from("20ms"));
        set(
            "history.ReplicationTaskProcessorShardQPS",
            Value::from(10000.0),
        );
        set(
            "history.ReplicationTaskProcessorStartWait",
            Value::from("1ns"),
        );
        set(
            "history.enableActivityLocalDispatchByDomain",
            Value::from(true),
        );
        set("history.enableCrossClusterOperations", Value::from(true));
        set(
            "history.normalDecisionScheduleToStartMaxAttempts",
            Value::from(3),
        );
        set("limit.pendingActivityCount.enabled", Value::from(true));
        set(
            "history.queueProcessorEnableGracefulSyncShutdown",
            Value::from(true),
        );
        set("history.queueProcessorSplitMaxLevel", Value::from(2));
        set(
            "history.queueProcessorPendingTaskSplitThreshold",
            serde_json::json!({"0": 1000, "1": 5000}),
        );
        set(
            "history.queueProcessorStuckTaskSplitThreshold",
            serde_json::json!({"0": 10, "1": 50}),
        );
        set(
            "history.queueProcessorRandomSplitProbability",
            Value::from(0.5),
        );
        set("history.enableStrongIdempotency", Value::from(true));
        let dc = Collection::new(inmem);
        Self::new(&dc, shard_number, 1024 * 1024, false, "")
    }

    /// Go `Config.GetShardID`.
    pub fn get_shard_id(&self, workflow_id: &str) -> u32 {
        crate::shard::ShardController::workflow_id_to_shard(
            workflow_id,
            self.number_of_shards as u32,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_history_defaults_are_present() {
        let c = Config::new(
            &Collection::new(Arc::new(InMemoryClient::new())),
            4096,
            4 << 20,
            false,
            "h",
        );
        assert_eq!(c.range_size_bits, 20);
        assert_eq!((c.rps)(), 3000);
        assert_eq!((c.persistence_max_qps)(), 9000);
        assert_eq!((c.history_cache_ttl)(), Duration::from_secs(3600));
        assert_eq!(c.host_name, "h");
    }

    #[test]
    fn test_config_overrides() {
        let c = Config::new_for_test();
        assert_eq!(
            (c.long_poll_expiration_interval)("d"),
            Duration::from_secs(10)
        );
        assert_eq!((c.queue_processor_split_max_level)(), 2);
        assert_eq!((c.queue_processor_random_split_probability)(), 0.5);
        assert_eq!(c.number_of_shards, 1);
    }
}
