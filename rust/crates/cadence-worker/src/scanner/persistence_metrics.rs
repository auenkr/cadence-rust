//! Request, latency and error metrics for the scanner's persistence calls.
use std::time::Duration;

use cadence_persistence::{
    history_contract::PersistenceError,
    matching_task_store::{BackendErrorKind, MatchingTaskStoreError},
};
use cadence_service_core::matching_metrics::HistogramSpec;

use crate::metrics::{self, Sink};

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

    pub fn finished(&self, sink: &Sink, elapsed: Duration, error: Option<ErrorClass>) {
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
