//! Request, latency and error metrics for the scanner's persistence calls.
use std::time::Duration;

use cadence_persistence::{
    history_contract::PersistenceError,
    matching_task_store::{BackendErrorKind, MatchingTaskStoreError},
};
use cadence_service_core::matching_metrics::{
    persistence_host_name, record_persistence_empty_response, record_persistence_host_latency,
    record_persistence_manual_latency, record_persistence_response_payload,
    record_persistence_response_rows, HistogramSpec,
};

use crate::metrics::{self, Sink};

pub(super) fn record_list_response(sink: &Sink, operation: &'static str, rows: usize, bytes: u64) {
    if rows == 0 {
        record_persistence_empty_response(sink.as_ref(), operation);
    } else {
        record_persistence_response_rows(sink.as_ref(), operation, rows as u64);
    }
    record_persistence_response_payload(sink.as_ref(), operation, bytes);
}

#[derive(Clone, Copy)]
pub(super) enum ErrorClass {
    BadRequest,
    ConditionFailed,
    NotFound,
    Busy,
    DbUnavailable,
    Timeout,
    Internal,
}

impl From<&MatchingTaskStoreError> for ErrorClass {
    fn from(error: &MatchingTaskStoreError) -> Self {
        match error {
            MatchingTaskStoreError::ConditionFailed(_) => Self::ConditionFailed,
            MatchingTaskStoreError::NotFound => Self::NotFound,
            MatchingTaskStoreError::Backend { kind, .. } => match kind {
                BackendErrorKind::BadRequest => Self::BadRequest,
                BackendErrorKind::DbUnavailable => Self::DbUnavailable,
                BackendErrorKind::Timeout => Self::Timeout,
                BackendErrorKind::Throttled => Self::Busy,
                _ => Self::Internal,
            },
            _ => Self::Internal,
        }
    }
}

impl From<&PersistenceError> for ErrorClass {
    fn from(error: &PersistenceError) -> Self {
        match error {
            PersistenceError::ConditionFailed(_) => Self::ConditionFailed,
            PersistenceError::EntityNotExists(_) => Self::NotFound,
            PersistenceError::Timeout(_) => Self::Timeout,
            PersistenceError::ServiceBusy(_) => Self::Busy,
            PersistenceError::DbUnavailable(_) => Self::DbUnavailable,
            _ => Self::Internal,
        }
    }
}

pub(super) struct Request<'a> {
    pub operation: &'static str,
    pub domain: Option<&'a str>,
    pub is_retry: bool,
}

impl Request<'_> {
    fn tags(&self) -> [(&str, &str); 2] {
        let retry = if self.is_retry { "true" } else { "false" };
        let scope = match self.domain {
            Some("") => ("domain", "_unknown_"),
            Some(domain) => ("domain", domain),
            None => ("task_category", "none"),
        };
        [("is_retry", retry), scope]
    }

    pub fn started(&self, sink: &Sink) {
        let counter = if self.domain.is_some() {
            metrics::inc_counter(
                sink.as_ref(),
                self.operation,
                "persistence_requests_rollup",
                &[],
            );
            "persistence_requests_per_domain"
        } else {
            "persistence_requests"
        };
        metrics::inc_counter(sink.as_ref(), self.operation, counter, &self.tags());
    }

    pub fn finished(
        &self,
        sink: &Sink,
        elapsed: Duration,
        error: Option<ErrorClass>,
        manual_latency_histogram: bool,
    ) {
        let tags = self.tags();
        let (latency, histogram) = if self.domain.is_some() {
            metrics::record_timer(
                sink.as_ref(),
                self.operation,
                "persistence_latency_rollup",
                elapsed,
            );
            self.histogram(sink, "persistence_latency_ns_rollup", elapsed, &[]);
            (
                "persistence_latency_per_domain",
                "persistence_latency_per_domain_ns",
            )
        } else {
            ("persistence_latency", "persistence_latency_ns")
        };
        metrics::record_timer_tagged_only(sink.as_ref(), self.operation, latency, elapsed, &tags);
        self.histogram(sink, histogram, elapsed, &tags);
        let host = persistence_host_name();
        if !host.is_empty() {
            record_persistence_host_latency(sink.as_ref(), host, elapsed);
        }
        if manual_latency_histogram {
            record_persistence_manual_latency(sink.as_ref(), self.operation, elapsed);
        }
        if let Some(error) = error {
            self.record_error(sink, error, &tags);
        }
    }

    fn histogram(&self, sink: &Sink, name: &'static str, elapsed: Duration, tags: &[(&str, &str)]) {
        let mut tags = tags.to_vec();
        tags.extend([
            ("histogram_start", "1ms"),
            ("histogram_end", "17m28.576s"),
            ("histogram_scale", "2"),
        ]);
        metrics::record_histogram_tagged(
            sink.as_ref(),
            self.operation,
            name,
            elapsed,
            HistogramSpec::GoDefault1ms100s,
            &tags,
        );
    }

    fn record_error(&self, sink: &Sink, error: ErrorClass, tags: &[(&str, &str)]) {
        let (specific, failure) = match error {
            ErrorClass::BadRequest => (
                Some((
                    "persistence_errors_bad_request",
                    "persistence_errors_bad_request_per_domain",
                    "persistence_errors_bad_request_rollup",
                )),
                false,
            ),
            ErrorClass::ConditionFailed => (
                Some((
                    "persistence_errors_condition_failed",
                    "persistence_errors_condition_failed_per_domain",
                    "persistence_errors_condition_failed_rollup",
                )),
                false,
            ),
            ErrorClass::NotFound => (
                Some((
                    "persistence_errors_entity_not_exists",
                    "persistence_errors_entity_not_exists_per_domain",
                    "persistence_errors_entity_not_exists_rollup",
                )),
                false,
            ),
            ErrorClass::Busy => (
                Some((
                    "persistence_errors_busy",
                    "persistence_errors_busy_per_domain",
                    "persistence_errors_busy_rollup",
                )),
                true,
            ),
            ErrorClass::DbUnavailable => (
                Some((
                    "persistence_errors_db_unavailable",
                    "persistence_errors_db_unavailable_per_domain",
                    "persistence_errors_db_unavailable_rollup",
                )),
                true,
            ),
            ErrorClass::Timeout => (
                Some((
                    "persistence_errors_timeout",
                    "persistence_errors_timeout_per_domain",
                    "persistence_errors_timeout_rollup",
                )),
                true,
            ),
            ErrorClass::Internal => (None, true),
        };
        if let Some((overall, domain, rollup)) = specific {
            let name = if self.domain.is_some() {
                metrics::inc_counter(sink.as_ref(), self.operation, rollup, &[]);
                domain
            } else {
                overall
            };
            metrics::inc_counter(sink.as_ref(), self.operation, name, tags);
        }
        if failure {
            let name = if self.domain.is_some() {
                metrics::inc_counter(
                    sink.as_ref(),
                    self.operation,
                    "persistence_errors_rollup",
                    &[],
                );
                "persistence_errors_per_domain"
            } else {
                "persistence_errors"
            };
            metrics::inc_counter(sink.as_ref(), self.operation, name, tags);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_service_core::matching_metrics::{MetricValue, RecordingMetricSink};
    use std::sync::Arc;

    #[test]
    fn list_response_reports_payload_and_empty_or_nonempty_rows() {
        let recorded = Arc::new(RecordingMetricSink::default());
        let sink: Sink = recorded.clone();
        record_list_response(&sink, "GetTasks", 0, 24);
        record_list_response(&sink, "GetAllHistoryTreeBranches", 3, 500);
        let events = recorded.events();
        assert_eq!(events[0].name, "persistence_empty_response");
        assert_eq!(events[1].name, "persistence_response_payload_size");
        assert_eq!(events[1].value, MetricValue::Count(24));
        assert_eq!(events[2].name, "persistence_response_row_size");
        assert_eq!(events[2].value, MetricValue::Count(3));
        assert_eq!(events[3].value, MetricValue::Count(500));
        for event in events {
            assert_eq!(event.tags.len(), 2);
            assert_eq!(event.tags["task_category"], "none");
        }
    }

    #[test]
    fn persistence_latency_uses_go_host_and_manual_histogram_scopes() {
        let recorded = Arc::new(RecordingMetricSink::default());
        let sink: Sink = recorded.clone();
        let request = Request {
            operation: "GetTasks",
            domain: Some("demo"),
            is_retry: true,
        };
        request.finished(&sink, Duration::from_millis(2), None, true);
        let events = recorded.events();
        let manual = events
            .iter()
            .find(|event| event.name == "persistence_latency_histogram")
            .unwrap();
        assert_eq!(manual.tags.len(), 1);
        assert_eq!(manual.tags["operation"], "GetTasks");
        assert_eq!(manual.histogram, Some(HistogramSpec::GoPersistenceLatency));
        let per_host = events
            .iter()
            .find(|event| event.name == "persistence_latency_histogram_per_host");
        let host = persistence_host_name();
        if host.is_empty() {
            assert!(per_host.is_none());
        } else {
            let per_host = per_host.unwrap();
            assert_eq!(per_host.tags["host"], host);
            assert_eq!(per_host.tags["operation"], "persistence_operations");
            assert_eq!(per_host.tags.len(), 2);
        }
    }
}
