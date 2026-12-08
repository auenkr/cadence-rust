//! Root rollup names declared by Go MetricDefs[Matching].

pub(crate) fn rollup(name: &str) -> Option<&'static str> {
    match name {
        "elasticsearch_requests_per_domain" => Some("elasticsearch_requests"),
        "elasticsearch_latency_per_domain" => Some("elasticsearch_latency"),
        "elasticsearch_latency_per_domain_ns" => Some("elasticsearch_latency_ns"),
        "elasticsearch_errors_per_domain" => Some("elasticsearch_errors"),
        "elasticsearch_errors_bad_request_per_domain" => Some("elasticsearch_errors_bad_request"),
        "elasticsearch_errors_busy_per_domain" => Some("elasticsearch_errors_busy"),
        "pinot_requests_per_domain" => Some("pinot_requests"),
        "pinot_latency_per_domain" => Some("pinot_latency"),
        "pinot_latency_per_domain_ns" => Some("pinot_latency_ns"),
        "pinot_errors_per_domain" => Some("pinot_errors"),
        "pinot_errors_bad_request_per_domain" => Some("pinot_errors_bad_request"),
        "pinot_errors_busy_per_domain" => Some("pinot_errors_busy"),
        "poll_success_per_tl" => Some("poll_success"),
        "poll_timeouts_per_tl" => Some("poll_timeouts"),
        "poll_success_sync_per_tl" => Some("poll_success_sync"),
        "lease_requests_per_tl" => Some("lease_requests"),
        "lease_failures_per_tl" => Some("lease_failures"),
        "condition_failed_errors_per_tl" => Some("condition_failed_errors"),
        "respond_query_failed_per_tl" => Some("respond_query_failed"),
        "sync_throttle_count_per_tl" => Some("sync_throttle_count"),
        "buffer_throttle_count_per_tl" => Some("buffer_throttle_count"),
        "buffer_unknown_task_dispatch_error_per_tl" => Some("buffer_unknown_task_dispatch_error"),
        "buffer_isolation_group_redirected_per_tl" => Some("buffer_isolation_group_redirected"),
        "buffer_isolation_group_redirect_failure_per_tl" => {
            Some("buffer_isolation_group_redirect_failure")
        }
        "buffer_isolation_group_misconfigured_failure_per_tl" => {
            Some("buffer_isolation_group_misconfigured_failure")
        }
        "tasks_expired_per_tl" => Some("tasks_expired"),
        "forwarded_per_tl" => Some("forwarded"),
        "forward_task_calls_per_tl" => Some("forward_task_calls"),
        "forward_task_errors_per_tl" => Some("forward_task_errors"),
        "sync_forward_task_throttle_errors_per_tl" => Some("sync_forward_task_throttle_errors"),
        "async_forward_task_throttle_errors_per_tl" => Some("async_forward_task_throttle_errors"),
        "forward_query_calls_per_tl" => Some("forward_query_calls"),
        "forward_query_errors_per_tl" => Some("forward_query_errors"),
        "forward_poll_calls_per_tl" => Some("forward_poll_calls"),
        "forward_poll_errors_per_tl" => Some("forward_poll_errors"),
        "syncmatch_latency_per_tl" => Some("syncmatch_latency"),
        "syncmatch_latency_per_tl_ns" => Some("syncmatch_latency_ns"),
        "asyncmatch_latency_per_tl" => Some("asyncmatch_latency"),
        "asyncmatch_latency_per_tl_ns" => Some("asyncmatch_latency_ns"),
        "asyncmatch_dispatch_timeouts_per_tl" => Some("asyncmatch_dispatch_timeouts"),
        "forward_task_latency_per_tl" => Some("forward_task_latency"),
        "forward_task_latency_per_tl_ns" => Some("forward_task_latency_ns"),
        "forward_query_latency_per_tl" => Some("forward_query_latency"),
        "forward_query_latency_per_tl_ns" => Some("forward_query_latency_ns"),
        "forward_poll_latency_per_tl" => Some("forward_poll_latency"),
        "forward_poll_latency_per_tl_ns" => Some("forward_poll_latency_ns"),
        "local_to_local_matches_per_tl" => Some("local_to_local_matches"),
        "local_to_remote_matches_per_tl" => Some("local_to_remote_matches"),
        "remote_to_local_matches_per_tl" => Some("remote_to_local_matches"),
        "remote_to_remote_matches_per_tl" => Some("remote_to_remote_matches"),
        "isolation_success_per_tl" => Some("isolation_success"),
        "poller_count_per_tl" => Some("poller_count"),
        "syncmatch_local_poll_latency_per_tl" => Some("syncmatch_local_poll_latency"),
        "syncmatch_local_poll_latency_per_tl_ns" => Some("syncmatch_local_poll_latency_ns"),
        "syncmatch_forward_poll_latency_per_tl" => Some("syncmatch_forward_poll_latency"),
        "syncmatch_forward_poll_latency_per_tl_ns" => Some("syncmatch_forward_poll_latency_ns"),
        "asyncmatch_local_poll_per_tl" => Some("asyncmatch_local_poll"),
        "asyncmatch_local_poll_attempt_per_tl" => Some("asyncmatch_local_poll_attempt"),
        "asyncmatch_local_poll_attempt_per_tl_counts" => {
            Some("asyncmatch_local_poll_attempt_counts")
        }
        "asyncmatch_local_poll_latency_per_tl" => Some("asyncmatch_local_poll_latency"),
        "asyncmatch_local_poll_latency_per_tl_ns" => Some("asyncmatch_local_poll_latency_ns"),
        "asyncmatch_forward_poll_per_tl" => Some("asyncmatch_forward_poll"),
        "asyncmatch_forward_poll_attempt_per_tl" => Some("asyncmatch_forward_poll_attempt"),
        "asyncmatch_forward_poll_attempt_per_tl_counts" => {
            Some("asyncmatch_forward_poll_attempt_counts")
        }
        "asyncmatch_forward_poll_latency_per_tl" => Some("asyncmatch_forward_poll_latency"),
        "asyncmatch_forward_poll_latency_per_tl_ns" => Some("asyncmatch_forward_poll_latency_ns"),
        "asyncmatch_local_poll_after_forward_failed_per_tl" => {
            Some("asyncmatch_local_poll_after_forward_failed")
        }
        "asyncmatch_local_poll_after_forward_failed_attempt_per_tl" => {
            Some("asyncmatch_local_poll_after_forward_failed_attempt")
        }
        "asyncmatch_local_poll_after_forward_failed_attempt_per_tl_counts" => {
            Some("asyncmatch_local_poll_after_forward_failed_attempt_counts")
        }
        "asyncmatch_local_poll_after_forward_failed_latency_per_tl" => {
            Some("asyncmatch_local_poll_after_forward_failed_latency")
        }
        "asyncmatch_local_poll_after_forward_failed_latency_per_tl_ns" => {
            Some("asyncmatch_local_poll_after_forward_failed_latency_ns")
        }
        "poll_local_match_latency_per_tl" => Some("poll_local_match_latency"),
        "poll_local_match_latency_per_tl_ns" => Some("poll_local_match_latency_ns"),
        "poll_forward_match_latency_per_tl" => Some("poll_forward_match_latency"),
        "poll_forward_match_latency_per_tl_ns" => Some("poll_forward_match_latency_ns"),
        "poll_local_match_after_forward_failed_latency_per_tl" => {
            Some("poll_local_match_after_forward_failed_latency")
        }
        "poll_local_match_after_forward_failed_latency_per_tl_ns" => {
            Some("poll_local_match_after_forward_failed_latency_ns")
        }
        "task_isolation_leak_per_tl" => Some("task_isolation_leak"),
        "partition_upscale_per_tl" => Some("partition_upscale"),
        "partition_downscale_per_tl" => Some("partition_downscale"),
        "partition_drained_per_tl" => Some("partition_drained"),
        "isolation_rebalance_per_tl" => Some("isolation_rebalance"),
        "ig_started_polling_per_tl" => Some("ig_started_polling"),
        "ig_stopped_polling_per_tl" => Some("ig_stopped_polling"),
        "ig_upscale_per_tl" => Some("ig_upscale"),
        "ig_downscale_per_tl" => Some("ig_downscale"),
        _ => None,
    }
}
