//! Worker metrics scope: `services.worker.metrics` through the shared exporter
//! runtime (StatsD/M3/Prometheus), tagged `cadence_service=cadence-worker`.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cadence_service_core::matching_metrics::{
    HistogramSpec, MetricEvent, MetricKind, MetricSink, MetricValue, NoopMetricSink,
};

pub type Sink = Arc<dyn MetricSink>;

pub(crate) struct CloudArchiveMetrics(pub(crate) Sink);

impl cadence_common::cloud_archiver::ArchiverMetrics for CloudArchiveMetrics {
    fn inc_counter(&self, scope: &str, domain: &str, name: &'static str) {
        self.add_counter(scope, domain, name, 1);
    }

    fn add_counter(&self, scope: &str, domain: &str, name: &'static str, delta: i64) {
        let domain = if domain.is_empty() {
            "_unknown_"
        } else {
            domain
        };
        add_counter(self.0.as_ref(), scope, name, delta, &[("domain", domain)]);
    }

    fn record_timer(&self, scope: &str, domain: &str, name: &'static str, value: i64) {
        let domain = if domain.is_empty() {
            "_unknown_"
        } else {
            domain
        };
        let duration = Duration::from_nanos(value.max(0) as u64);
        for domain in [domain, "all"] {
            record_timer_tagged_only(
                self.0.as_ref(),
                scope,
                name,
                duration,
                &[("domain", domain)],
            );
        }
    }

    fn int_histogram(&self, scope: &str, domain: &str, name: &'static str, value: i64) {
        let domain = if domain.is_empty() {
            "_unknown_"
        } else {
            domain
        };
        for domain in [domain, "all"] {
            if name == CADENCE_LATENCY_HISTOGRAM {
                record_histogram_tagged(
                    self.0.as_ref(),
                    scope,
                    name,
                    Duration::from_nanos(value.max(0) as u64),
                    HistogramSpec::GoLow1ms100s,
                    &[
                        ("domain", domain),
                        ("histogram_start", "1ms"),
                        ("histogram_end", "17m28.576s"),
                        ("histogram_scale", "1"),
                    ],
                );
            } else {
                self.0.record(MetricEvent {
                    name,
                    kind: MetricKind::Histogram,
                    value: MetricValue::Count(value),
                    tags: tags(
                        scope,
                        &[
                            ("domain", domain),
                            ("histogram_start", "8"),
                            ("histogram_end", "34359738368"),
                            ("histogram_scale", "2"),
                        ],
                    ),
                    histogram: Some(HistogramSpec::GoMid8B16MB),
                });
            }
        }
    }
}

pub fn noop() -> Sink {
    Arc::new(NoopMetricSink)
}

/// Builds the worker sink; absent/invalid reporter is a no-op scope like Go.
pub fn worker_metrics_sink(config: &cadence_service_core::config::Config) -> Sink {
    use cadence_service_core::matching_metrics_runtime::MatchingMetricsRuntime;
    let Some(service) = config.services.get("worker") else {
        return noop();
    };
    let runtime = MatchingMetricsRuntime::new_for_service(
        &service.metrics,
        Some(&service.pprof),
        cadence_service_core::matching_metrics_migration::MigrationPolicy {
            histograms: config.histograms.clone(),
            gauges: config.gauge_migration.clone(),
            counters: config.counter_migration.clone(),
        },
        "cadence-worker",
    );
    match runtime {
        Ok(mut runtime) => {
            let sink = runtime.sink();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = runtime.start().await;
                    std::future::pending::<()>().await;
                });
            }
            sink
        }
        Err(error) => {
            eprintln!("worker metrics disabled: {error}");
            noop()
        }
    }
}

fn tags(operation: &str, extra: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut t = BTreeMap::new();
    t.insert("operation".to_owned(), operation.to_owned());
    for (k, v) in extra {
        t.insert((*k).to_owned(), (*v).to_owned());
    }
    t
}

pub fn inc_counter(
    sink: &dyn MetricSink,
    operation: &str,
    name: &'static str,
    extra: &[(&str, &str)],
) {
    add_counter(sink, operation, name, 1, extra);
}

pub fn add_counter(
    sink: &dyn MetricSink,
    operation: &str,
    name: &'static str,
    delta: i64,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Counter,
        value: MetricValue::Count(delta),
        tags: tags(operation, extra),
        histogram: None,
    });
}

pub fn update_gauge(sink: &dyn MetricSink, operation: &str, name: &'static str, value: f64) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Gauge,
        value: MetricValue::Number(value),
        tags: tags(operation, &[]),
        histogram: None,
    });
}

/// Go `scope.Tagged(...).UpdateGauge(name, value)`.
pub fn update_gauge_tagged(
    sink: &dyn MetricSink,
    operation: &str,
    name: &'static str,
    value: f64,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Gauge,
        value: MetricValue::Number(value),
        tags: tags(operation, extra),
        histogram: None,
    });
}

pub fn record_timer(sink: &dyn MetricSink, operation: &str, name: &'static str, d: Duration) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Timer,
        value: MetricValue::Duration(d),
        tags: tags(operation, &[]),
        histogram: None,
    });
}

/// Go `StartTimerWithExponentialHistogram(...).Stop()`: timer plus Low1ms100s
/// exponential histogram.
pub fn record_timer_and_histogram(
    sink: &dyn MetricSink,
    operation: &str,
    timer: &'static str,
    histogram: &'static str,
    d: Duration,
) {
    record_timer(sink, operation, timer, d);
    sink.record(MetricEvent {
        name: histogram,
        kind: MetricKind::Histogram,
        value: MetricValue::Duration(d),
        tags: tags(operation, &[]),
        histogram: Some(HistogramSpec::GoLow1ms100s),
    });
}

/// Timer + Low1ms100s histogram with extra tags (Go scope with `DomainTag`).
pub fn record_timer_tagged(
    sink: &dyn MetricSink,
    operation: &str,
    timer: &'static str,
    histogram: &'static str,
    d: Duration,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name: timer,
        kind: MetricKind::Timer,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: None,
    });
    sink.record(MetricEvent {
        name: histogram,
        kind: MetricKind::Histogram,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: Some(HistogramSpec::GoLow1ms100s),
    });
}

pub const CADENCE_LATENCY: &str = "cadence_latency";
pub const CADENCE_LATENCY_HISTOGRAM: &str = "cadence_latency_ns";
pub const ARCHIVER_NON_RETRYABLE_ERROR_COUNT: &str = "archiver_non_retryable_error";

// Go defs.go names used by the worker.
pub const DOMAIN_REPLICATION_TASK_SCOPE: &str = "DomainReplicationTask";
pub const REPLICATOR_MESSAGES: &str = "replicator_messages";
pub const REPLICATOR_FAILURES: &str = "replicator_errors";
pub const REPLICATOR_LATENCY: &str = "replicator_latency";
pub const REPLICATOR_LATENCY_NS: &str = "replicator_latency_ns";
pub const REPLICATOR_DLQ_FAILURES: &str = "replicator_dlq_enqueue_fails";
pub const DOMAIN_REPLICATION_ENQUEUE_DLQ_COUNT: &str = "domain_replication_dlq_enqueue_requests";

/// Go `scope.ExponentialHistogram(name, d)` with the metric's own buckets.
pub fn record_histogram_tagged(
    sink: &dyn MetricSink,
    operation: &str,
    name: &'static str,
    d: Duration,
    spec: HistogramSpec,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Histogram,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: Some(spec),
    });
}

/// Counter with exactly the given tags (no `operation` tag), as Go SDK
/// `workflow.GetMetricsScope(ctx)` scopes emit.
pub fn add_counter_untagged_op(
    sink: &dyn MetricSink,
    name: &'static str,
    delta: i64,
    extra: &[(&str, &str)],
) {
    let mut t = BTreeMap::new();
    for (k, v) in extra {
        t.insert((*k).to_owned(), (*v).to_owned());
    }
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Counter,
        value: MetricValue::Count(delta),
        tags: t,
        histogram: None,
    });
}

/// Go tally `Timer.Record` with the scope's tags.
pub fn record_timer_tagged_only(
    sink: &dyn MetricSink,
    operation: &str,
    name: &'static str,
    d: Duration,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name,
        kind: MetricKind::Timer,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: None,
    });
}

/// Go `scope.Tagged(...).StartTimerWithExponentialHistogram(timer, histogram).Stop()`.
pub fn record_timer_and_histogram_tagged(
    sink: &dyn MetricSink,
    operation: &str,
    timer: &'static str,
    histogram: &'static str,
    d: Duration,
    extra: &[(&str, &str)],
) {
    sink.record(MetricEvent {
        name: timer,
        kind: MetricKind::Timer,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: None,
    });
    sink.record(MetricEvent {
        name: histogram,
        kind: MetricKind::Histogram,
        value: MetricValue::Duration(d),
        tags: tags(operation, extra),
        histogram: Some(HistogramSpec::GoLow1ms100s),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_service_core::matching_metrics::RecordingMetricSink;

    #[test]
    fn counter_carries_operation_and_domain_tag() {
        let sink = RecordingMetricSink::default();
        inc_counter(
            &sink,
            DOMAIN_REPLICATION_TASK_SCOPE,
            DOMAIN_REPLICATION_ENQUEUE_DLQ_COUNT,
            &[("domain", "d")],
        );
        let ev = sink.events();
        assert_eq!(ev[0].name, "domain_replication_dlq_enqueue_requests");
        assert_eq!(ev[0].tags["operation"], "DomainReplicationTask");
        assert_eq!(ev[0].tags["domain"], "d");
    }

    #[test]
    fn timer_and_histogram_emit_both() {
        let sink = RecordingMetricSink::default();
        record_timer_and_histogram(
            &sink,
            "X",
            REPLICATOR_LATENCY,
            REPLICATOR_LATENCY_NS,
            Duration::from_millis(3),
        );
        let ev = sink.events();
        assert_eq!(ev.len(), 2);
        assert_eq!(ev[1].histogram, Some(HistogramSpec::GoLow1ms100s));
    }
}
