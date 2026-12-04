//! Go `archiver/workflow.go`, `pump.go` and `handler.go` on the SDK runtime.

use std::rc::Rc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::archiver::replay_metrics::{
    ReplayMetrics, Stopwatch, ARCHIVER_SCOPE, NON_DOMAIN, PUMP_SCOPE, WORKFLOW_SCOPE,
};
use crate::archiver::request::{ArchivalTarget, ArchiveRequest};
use crate::archiver::util::{hash, hashes_equal, max_archival_iteration_timeout};
use crate::archiver::{
    ARCHIVE_VISIBILITY_ACTIVITY_TYPE, DELETE_ACTIVITY_TYPE, SIGNAL_NAME, UPLOAD_ACTIVITY_TYPE,
};
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityOptions, RetryPolicy, SignalChannel, WorkflowContext, WorkflowError, WorkflowResult,
};
use crate::sdk::coroutine::WorkflowChannel;
use crate::sdk::features::{LocalActivityOptions, LocalFailure};

/// Go `uploadHistoryActivityNonRetryableErrors`.
pub const ERR_UPLOAD_NON_RETRIABLE: &str = "upload non-retriable error";
pub const ERR_DELETE_NON_RETRIABLE: &str = "delete non-retriable error";
pub const ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE: &str = "archive visibility non-retriable error";
const PANIC_REASON: &str = "cadenceInternal:Panic";

/// Go `dynamicConfigResult` (recorded in a SideEffect; Go JSON field names,
/// `time.Duration` as nanoseconds).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DynamicConfigResult {
    #[serde(rename = "ArchiverConcurrency")]
    pub archiver_concurrency: i64,
    #[serde(rename = "ArchivalsPerIteration")]
    pub archivals_per_iteration: i64,
    #[serde(rename = "TimelimitPerIteration")]
    pub timelimit_per_iteration: i64,
}

/// Values the workflow reads from dynamic config (Go `archiver.Config`).
pub trait ArchiverWorkflowConfig {
    fn archiver_concurrency(&self) -> i64;
    fn archivals_per_iteration(&self) -> i64;
    fn time_limit_per_archival_iteration(&self) -> Duration;
}

/// Runs the deleteHistoryActivity body as a local activity.
pub type DeleteHistoryFn = Rc<dyn Fn(&ArchiveRequest) -> Result<(), LocalFailure>>;

/// Caps a configured per-iteration time limit at the workflow maximum. Go
/// computes this inside a SideEffect so replays reuse the recorded value.
pub fn iteration_time_limit(configured: Duration) -> Duration {
    configured.min(max_archival_iteration_timeout())
}

fn retry(non_retriable: &str) -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::from_secs(1),
        backoff_coefficient: 2.0,
        expiration_interval: Duration::from_secs(5 * 60),
        non_retriable_error_reasons: vec![PANIC_REASON.to_owned(), non_retriable.to_owned()],
        ..Default::default()
    }
}

fn activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(60),
        start_to_close: Duration::from_secs(60),
        retry_policy: Some(retry(ERR_UPLOAD_NON_RETRIABLE)),
        ..Default::default()
    }
}

/// Go `archivalWorkflowHelper`.
pub async fn archival_workflow(
    ctx: WorkflowContext,
    input: Vec<u8>,
    config: &dyn ArchiverWorkflowConfig,
    delete: DeleteHistoryFn,
    sink: crate::metrics::Sink,
) -> WorkflowResult {
    let m = ReplayMetrics::new(&ctx, sink);
    m.inc(WORKFLOW_SCOPE, "archiver_workflow_started");
    let latency_start = ctx.now_nanos();
    let sw = m.start_timer(WORKFLOW_SCOPE, "cadence_latency", None, &[NON_DOMAIN]);
    let stop_timers = |sw: Stopwatch| {
        sw.stop();
        m.histogram(
            WORKFLOW_SCOPE,
            "cadence_latency_ns",
            nanos_since(&ctx, latency_start),
            &[NON_DOMAIN],
        );
    };
    let carryover: Vec<ArchiveRequest> = if input.is_empty() {
        Vec::new()
    } else {
        converter::decode::<Option<Vec<ArchiveRequest>>>(&input)
            .map_err(|e| WorkflowError::generic(e.to_string()))?
            .unwrap_or_default()
    };
    let dc: DynamicConfigResult = ctx.side_effect(|| DynamicConfigResult {
        archiver_concurrency: config.archiver_concurrency(),
        archivals_per_iteration: config.archivals_per_iteration(),
        timelimit_per_iteration: iteration_time_limit(config.time_limit_per_archival_iteration())
            .as_nanos() as i64,
    })?;
    let request_ch: WorkflowChannel<ArchiveRequest> =
        ctx.new_buffered_channel(dc.archivals_per_iteration.max(0) as usize);
    let handler = Handler::new(
        &ctx,
        dc.archiver_concurrency.max(0) as usize,
        request_ch.clone(),
        delete,
        m.clone(),
    );
    let handler_sw = m.start_timer(
        WORKFLOW_SCOPE,
        "archiver_handle_all_requests_latency",
        None,
        &[],
    );
    handler.start();
    let signal_ch = ctx.signal_channel(SIGNAL_NAME);
    let pump = Pump {
        ctx: ctx.clone(),
        carryover,
        timeout: Duration::from_nanos(dc.timelimit_per_iteration.max(0) as u64),
        request_limit: dc.archivals_per_iteration.max(0) as usize,
        request_ch,
        signal_ch: signal_ch.clone(),
        metrics: m.clone(),
    };
    let mut pump_result = pump.run().await;
    m.add(
        WORKFLOW_SCOPE,
        "archiver_num_pumped_requests",
        pump_result.pumped_hashes.len() as i64,
    );
    let handled = handler.finished().await;
    handler_sw.stop();
    m.add(
        WORKFLOW_SCOPE,
        "archiver_num_handled_requests",
        handled.len() as i64,
    );
    if !hashes_equal(&pump_result.pumped_hashes, &handled) {
        if !ctx.is_replaying() {
            eprintln!("archiver: handled archival requests do not match pumped archival requests");
        }
        m.inc(WORKFLOW_SCOPE, "archiver_pumped_not_equal_handled");
    }
    if pump_result.timeout_without_signals {
        m.inc(WORKFLOW_SCOPE, "archiver_workflow_stopping");
        stop_timers(sw);
        return Ok(None);
    }
    while let Some(request) = signal_ch.receive_async::<ArchiveRequest>() {
        pump_result.unhandled_carryover.push(request);
    }
    stop_timers(sw);
    Err(ctx.continue_as_new(&pump_result.unhandled_carryover))
}

/// Go `PumpResult`.
#[derive(Debug, Default)]
pub struct PumpResult {
    pub pumped_hashes: Vec<u64>,
    pub unhandled_carryover: Vec<ArchiveRequest>,
    pub timeout_without_signals: bool,
}

/// Go `pump`.
pub struct Pump {
    pub ctx: WorkflowContext,
    pub carryover: Vec<ArchiveRequest>,
    pub timeout: Duration,
    pub request_limit: usize,
    pub request_ch: WorkflowChannel<ArchiveRequest>,
    pub signal_ch: SignalChannel,
    pub metrics: ReplayMetrics,
}

impl Pump {
    /// Go `pump.Run`: blocks until the timeout or the request limit; closes
    /// the request channel before returning.
    pub async fn run(self) -> PumpResult {
        let m = &self.metrics;
        let latency_start = self.ctx.now_nanos();
        let sw = m.start_timer(PUMP_SCOPE, "cadence_latency", None, &[NON_DOMAIN]);
        let stop_timers = |sw: Stopwatch| {
            sw.stop();
            m.histogram(
                PUMP_SCOPE,
                "cadence_latency_ns",
                nanos_since(&self.ctx, latency_start),
                &[NON_DOMAIN],
            );
        };
        let bound = self.carryover.len().min(self.request_limit);
        let mut result = PumpResult {
            unhandled_carryover: self.carryover[bound..].to_vec(),
            ..Default::default()
        };
        m.gauge(
            PUMP_SCOPE,
            "archiver_backlog_size",
            result.unhandled_carryover.len() as f64,
        );
        for request in &self.carryover[..bound] {
            self.request_ch.send(request.clone()).await;
            result.pumped_hashes.push(hash(request));
        }
        if result.pumped_hashes.len() == self.request_limit {
            stop_timers(sw);
            self.request_ch.close();
            return result;
        }
        let mut timer = self.ctx.timer(self.timeout);
        loop {
            // Go selector: the timer future was added first.
            let fired = std::future::poll_fn(|cx| {
                use std::future::Future;
                match std::pin::Pin::new(&mut timer).poll(cx) {
                    std::task::Poll::Ready(_) => std::task::Poll::Ready(None),
                    std::task::Poll::Pending => {
                        match std::pin::Pin::new(&mut self.signal_ch.receive::<ArchiveRequest>())
                            .poll(cx)
                        {
                            std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                            std::task::Poll::Pending => std::task::Poll::Pending,
                        }
                    }
                }
            })
            .await;
            match fired {
                None => {
                    m.inc(PUMP_SCOPE, "archiver_pump_timeout");
                    if self.carryover.len() == result.pumped_hashes.len() {
                        m.inc(PUMP_SCOPE, "archiver_pump_timeout_without_signals");
                        result.timeout_without_signals = true;
                    }
                    break;
                }
                Some(request) => {
                    // An undecodable signal is dropped (Go would fail Receive's decode).
                    let Some(request) = request else { continue };
                    self.request_ch.send(request.clone()).await;
                    result.pumped_hashes.push(hash(&request));
                    if result.pumped_hashes.len() == self.request_limit {
                        m.inc(PUMP_SCOPE, "archiver_pump_signal_threshold");
                        break;
                    }
                }
            }
        }
        stop_timers(sw);
        self.request_ch.close();
        result
    }
}

/// Go `handler`.
pub struct Handler {
    ctx: WorkflowContext,
    concurrency: usize,
    request_ch: WorkflowChannel<ArchiveRequest>,
    result_ch: WorkflowChannel<Vec<u64>>,
    delete: DeleteHistoryFn,
    metrics: ReplayMetrics,
}

impl Handler {
    pub fn new(
        ctx: &WorkflowContext,
        concurrency: usize,
        request_ch: WorkflowChannel<ArchiveRequest>,
        delete: DeleteHistoryFn,
        metrics: ReplayMetrics,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            concurrency,
            request_ch,
            result_ch: ctx.new_channel(),
            delete,
            metrics,
        }
    }

    /// Go `handler.Start`: `concurrency` coroutines drain the request channel.
    pub fn start(&self) {
        self.metrics.inc(ARCHIVER_SCOPE, "archiver_started");
        for _ in 0..self.concurrency {
            let (ctx, request_ch, result_ch, delete, m) = (
                self.ctx.clone(),
                self.request_ch.clone(),
                self.result_ch.clone(),
                self.delete.clone(),
                self.metrics.clone(),
            );
            self.ctx.go(async move {
                m.inc(ARCHIVER_SCOPE, "archiver_coroutine_started");
                let mut handled = Vec::new();
                while let Some(request) = request_ch.receive().await {
                    handle_request(&ctx, &request, &delete, &m).await;
                    handled.push(hash(&request));
                }
                result_ch.send(handled).await;
                m.inc(ARCHIVER_SCOPE, "archiver_coroutine_stopped");
            });
        }
    }

    /// Go `handler.Finished`.
    pub async fn finished(&self) -> Vec<u64> {
        let mut handled = Vec::new();
        for _ in 0..self.concurrency {
            if let Some(sub) = self.result_ch.receive().await {
                handled.extend(sub);
            }
        }
        self.metrics.inc(ARCHIVER_SCOPE, "archiver_stopped");
        handled
    }
}

/// Go `handler.handleRequest`: one coroutine per target, wait for all.
async fn handle_request(
    ctx: &WorkflowContext,
    request: &ArchiveRequest,
    delete: &DeleteHistoryFn,
    m: &ReplayMetrics,
) {
    let targets = match &request.targets {
        Some(t) if !t.is_empty() => t.clone(),
        _ => vec![ArchivalTarget::History],
    };
    let shared = Rc::new(request.clone());
    let mut pending: Vec<WorkflowChannel<()>> = Vec::new();
    for target in targets {
        let done: WorkflowChannel<()> = ctx.new_channel();
        pending.push(done.clone());
        let (c, r, d, mm) = (ctx.clone(), shared.clone(), delete.clone(), m.clone());
        match target {
            ArchivalTarget::History => ctx.go(async move {
                handle_history_request(&c, &r, &d, &mm).await;
                done.close();
            }),
            ArchivalTarget::Visibility => ctx.go(async move {
                handle_visibility_request(&c, &r, &mm).await;
                done.close();
            }),
        }
    }
    for done in pending {
        done.receive().await;
    }
}

async fn handle_history_request(
    ctx: &WorkflowContext,
    request: &ArchiveRequest,
    delete: &DeleteHistoryFn,
    m: &ReplayMetrics,
) {
    let log = !ctx.is_replaying();
    let sw = m.start_timer(
        ARCHIVER_SCOPE,
        "archiver_handle_history_request_latency",
        Some("archiver_handle_history_request_latency_ns"),
        &[],
    );
    let upload_sw = m.start_timer(
        ARCHIVER_SCOPE,
        "archiver_upload_with_retries_latency",
        Some("archiver_upload_with_retries_latency_ns"),
        &[],
    );
    let upload = ctx
        .execute_activity(UPLOAD_ACTIVITY_TYPE, &activity_options(), request)
        .await;
    upload_sw.stop();
    if let Err(e) = &upload {
        m.inc(ARCHIVER_SCOPE, "archiver_upload_failed_all_retries");
        if log {
            eprintln!(
                "archiver: failed to archive history, will move on to deleting history without archiving: wf={} run={} err={e:?}",
                request.workflow_id, request.run_id
            );
        }
    } else {
        m.inc(ARCHIVER_SCOPE, "archiver_upload_success");
    }
    let lao = LocalActivityOptions {
        schedule_to_close: Duration::from_secs(60),
        retry_policy: Some(retry(ERR_DELETE_NON_RETRIABLE)),
    };
    let delete_sw = m.start_timer(
        ARCHIVER_SCOPE,
        "archiver_delete_with_retries_latency",
        Some("archiver_delete_with_retries_latency_ns"),
        &[],
    );
    let (d, r) = (delete.clone(), request.clone());
    let deleted = ctx
        .execute_local_activity_err_only(DELETE_ACTIVITY_TYPE, &lao, move || d(&r))
        .await;
    delete_sw.stop();
    if let Err(e) = &deleted {
        m.inc(ARCHIVER_SCOPE, "archiver_delete_failed_all_retries");
        if log {
            eprintln!(
                "archiver: deleting history failed, this means zombie histories are left: wf={} run={} err={e:?}",
                request.workflow_id, request.run_id
            );
        }
    } else {
        m.inc(ARCHIVER_SCOPE, "archiver_delete_success");
    }
    sw.stop();
}

async fn handle_visibility_request(
    ctx: &WorkflowContext,
    request: &ArchiveRequest,
    m: &ReplayMetrics,
) {
    let sw = m.start_timer(
        ARCHIVER_SCOPE,
        "archiver_handle_visibility_request_latency",
        Some("archiver_handle_visibility_request_latency_ns"),
        &[],
    );
    let result = ctx
        .execute_activity(
            ARCHIVE_VISIBILITY_ACTIVITY_TYPE,
            &activity_options(),
            request,
        )
        .await;
    if let Err(e) = result {
        m.inc(
            ARCHIVER_SCOPE,
            "archiver_handle_visibility_failed_all_retries",
        );
        if !ctx.is_replaying() {
            eprintln!(
                "archiver: failed to archive workflow visibility record: wf={} run={} err={e:?}",
                request.workflow_id, request.run_id
            );
        }
    } else {
        m.inc(ARCHIVER_SCOPE, "archiver_handle_visibility_success");
    }
    sw.stop();
}

/// Go `workflow.Now(ctx).Sub(start)`.
fn nanos_since(ctx: &WorkflowContext, start: i64) -> Duration {
    Duration::from_nanos(ctx.now_nanos().saturating_sub(start).max(0) as u64)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::iteration_time_limit;

    #[test]
    fn keeps_limits_below_the_workflow_maximum() {
        let limit = Duration::from_secs(60);
        assert_eq!(iteration_time_limit(limit), limit);
    }

    #[test]
    fn caps_limits_above_half_the_workflow_timeout() {
        let maximum = Duration::from_secs(15 * 24 * 60 * 60);
        assert_eq!(
            iteration_time_limit(Duration::from_secs(365 * 24 * 60 * 60)),
            maximum
        );
        assert_eq!(iteration_time_limit(maximum), maximum);
    }
}
