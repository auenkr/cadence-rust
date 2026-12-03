//! Go `archiver/replay_metrics_client.go`: metrics that are dropped while the
//! workflow is replaying. A stopwatch started during replay is a no-op.

use std::time::{Duration, Instant};

use cadence_service_core::matching_metrics::HistogramSpec;

use crate::metrics::{self, Sink};
use crate::sdk::core::WorkflowContext;

pub const ARCHIVER_SCOPE: &str = "Archiver";
pub const PUMP_SCOPE: &str = "ArchiverPump";
pub const WORKFLOW_SCOPE: &str = "ArchiverArchivalWorkflow";
/// Go `metrics.NonDomainTag()`.
pub const NON_DOMAIN: (&str, &str) = ("domain", "-1");

#[derive(Clone)]
pub struct ReplayMetrics {
    ctx: WorkflowContext,
    sink: Sink,
}

/// Go `Stopwatch`; `None` start = Go `NopStopwatch` (started during replay).
pub struct Stopwatch {
    sink: Sink,
    scope: &'static str,
    timer: &'static str,
    histogram: Option<&'static str>,
    tags: &'static [(&'static str, &'static str)],
    start: Option<Instant>,
}

impl Stopwatch {
    pub fn stop(self) {
        let Some(start) = self.start else { return };
        let d = start.elapsed();
        metrics::record_timer_tagged_only(self.sink.as_ref(), self.scope, self.timer, d, self.tags);
        if let Some(h) = self.histogram {
            metrics::record_histogram_tagged(
                self.sink.as_ref(),
                self.scope,
                h,
                d,
                HistogramSpec::GoLow1ms100s,
                self.tags,
            );
        }
    }
}

impl ReplayMetrics {
    pub fn new(ctx: &WorkflowContext, sink: Sink) -> Self {
        Self {
            ctx: ctx.clone(),
            sink,
        }
    }

    fn live(&self) -> bool {
        !self.ctx.is_replaying()
    }

    pub fn inc(&self, scope: &str, name: &'static str) {
        self.add(scope, name, 1);
    }

    pub fn add(&self, scope: &str, name: &'static str, delta: i64) {
        if self.live() {
            metrics::add_counter(self.sink.as_ref(), scope, name, delta, &[]);
        }
    }

    pub fn gauge(&self, scope: &str, name: &'static str, value: f64) {
        if self.live() {
            metrics::update_gauge(self.sink.as_ref(), scope, name, value);
        }
    }

    /// Go `ExponentialHistogram` on a replay scope (Low1ms100s buckets).
    pub fn histogram(&self, scope: &str, name: &'static str, d: Duration, tags: &[(&str, &str)]) {
        if self.live() {
            metrics::record_histogram_tagged(
                self.sink.as_ref(),
                scope,
                name,
                d,
                HistogramSpec::GoLow1ms100s,
                tags,
            );
        }
    }

    /// Go `StartTimer` / `StartTimerWithExponentialHistogram`.
    pub fn start_timer(
        &self,
        scope: &'static str,
        timer: &'static str,
        histogram: Option<&'static str>,
        tags: &'static [(&'static str, &'static str)],
    ) -> Stopwatch {
        Stopwatch {
            sink: self.sink.clone(),
            scope,
            timer,
            histogram,
            tags,
            start: self.live().then(Instant::now),
        }
    }
}
