//! Activity task poller (port of `activityTaskPoller`/`activityTaskHandler`):
//! polls, runs the registered activity, heartbeats and reports the outcome.
//! Retries are driven by the server from the activity's retry policy; this
//! worker only reports each attempt's result.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cadence_proto::api as pb;
use tokio::sync::{watch, Semaphore};

use super::core::REASON_GENERIC;
use super::poll_limit::poll_with_limit;
use crate::client::CadenceClient;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivityFailure {
    /// Failure with an application reason (retried per the retry policy).
    Failed { reason: String, details: Vec<u8> },
    /// The activity observed its cancellation request.
    Canceled,
    /// Cancelled with details (Go `NewCanceledError(details)`).
    CanceledWith(Vec<u8>),
}

impl ActivityFailure {
    pub fn generic(message: impl AsRef<str>) -> Self {
        Self::Failed {
            reason: REASON_GENERIC.to_owned(),
            details: message.as_ref().as_bytes().to_vec(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ActivityInfo {
    pub activity_id: String,
    pub activity_type: String,
    pub workflow_id: String,
    pub run_id: String,
    /// Go `activity.Info.WorkflowType.Name`.
    pub workflow_type: String,
    pub workflow_domain: String,
    pub attempt: i32,
    pub heartbeat_details: Option<Vec<u8>>,
}

/// Go SDK WithActivityTask takes the earlier deadline for this attempt.
fn activity_remaining(task: &pb::PollForActivityTaskResponse, now: SystemTime) -> Option<Duration> {
    fn end(time: &prost_types::Timestamp, timeout: &prost_types::Duration) -> i128 {
        (i128::from(time.seconds) + i128::from(timeout.seconds)) * 1_000_000_000
            + i128::from(time.nanos)
            + i128::from(timeout.nanos)
    }

    let schedule = task
        .scheduled_time_of_this_attempt
        .as_ref()
        .zip(task.schedule_to_close_timeout.as_ref());
    let start = task
        .started_time
        .as_ref()
        .zip(task.start_to_close_timeout.as_ref());
    let deadline = schedule
        .into_iter()
        .chain(start)
        .map(|(time, timeout)| end(time, timeout))
        .min()?;
    let now = now.duration_since(UNIX_EPOCH).ok()?;
    let remaining = deadline - i128::try_from(now.as_nanos()).ok()?;
    Some(Duration::from_nanos(
        u64::try_from(remaining.max(0)).unwrap_or(u64::MAX),
    ))
}

#[derive(Clone)]
pub struct ActivityContext {
    pub info: ActivityInfo,
    client: CadenceClient,
    task_token: Vec<u8>,
    identity: String,
    cancel: watch::Sender<bool>,
    heartbeat_timeout: Duration,
    deadline: Option<Instant>,
}

impl ActivityContext {
    #[allow(clippy::result_large_err)]
    /// Go `activity.RecordHeartbeat`; also learns about server-side cancellation.
    pub async fn record_heartbeat(&self, details: Option<Vec<u8>>) -> Result<(), tonic::Status> {
        let mut client = self.client.clone();
        let result = client
            .heartbeat_activity_task(
                self.task_token.clone(),
                details.map(|data| pb::Payload { data }),
                self.identity.clone(),
            )
            .await;
        let cancelled = match &result {
            Ok(response) => response.cancel_requested,
            Err(status) => heartbeat_cancellation(status),
        };
        if cancelled {
            self.cancel.send_replace(true);
        }
        result.map(|_| ())
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(crate) fn remaining_time(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    pub fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    pub(crate) fn context_error(&self) -> Option<&'static str> {
        if self.is_cancelled() {
            Some("context canceled")
        } else if self.remaining_time().is_some_and(|time| time.is_zero()) {
            Some("context deadline exceeded")
        } else {
            None
        }
    }

    /// Wait for the context errors that Go activities observe through ctx.Done.
    pub(crate) async fn done(&self) -> &'static str {
        let mut cancel = self.cancel.subscribe();
        tokio::select! {
            biased;
            _ = cancel.wait_for(|cancelled| *cancelled) => "context canceled",
            () = async {
                match self.deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                    None => std::future::pending().await,
                }
            } => "context deadline exceeded",
        }
    }

    /// Apply the frontend client's per-call timeout inside the activity context.
    pub(crate) fn frontend_request<T>(&self, message: T) -> tonic::Request<T> {
        match self.remaining_time() {
            Some(remaining) => crate::client::req_with_timeout(message, remaining),
            None => tonic::Request::new(message),
        }
    }

    #[allow(clippy::result_large_err)]
    pub(crate) async fn frontend_call<T>(
        &self,
        rpc: impl Future<Output = Result<T, tonic::Status>>,
    ) -> Result<T, tonic::Status> {
        tokio::select! {
            biased;
            error = self.done() => Err(if self.is_cancelled() {
                tonic::Status::cancelled(error)
            } else {
                tonic::Status::deadline_exceeded(error)
            }),
            result = rpc => result,
        }
    }
}

fn heartbeat_cancellation(status: &tonic::Status) -> bool {
    matches!(
        crate::parentclosepolicy_processor::detail_name(status).as_str(),
        "uber.cadence.api.v1.EntityNotExistsError"
            | "uber.cadence.api.v1.WorkflowExecutionAlreadyCompletedError"
            | "uber.cadence.api.v1.DomainNotActiveError"
    )
}

pub type ActivityOutput = Result<Option<Vec<u8>>, ActivityFailure>;
pub type ActivityFn = Arc<
    dyn Fn(ActivityContext, Vec<u8>) -> Pin<Box<dyn Future<Output = ActivityOutput> + Send>>
        + Send
        + Sync,
>;

#[derive(Clone, Default)]
pub struct ActivityRegistry {
    activities: HashMap<String, ActivityFn>,
}

impl ActivityRegistry {
    pub fn register<F, Fut>(&mut self, name: &str, f: F)
    where
        F: Fn(ActivityContext, Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ActivityOutput> + Send + 'static,
    {
        self.activities
            .insert(name.to_owned(), Arc::new(move |c, i| Box::pin(f(c, i))));
    }

    pub fn get(&self, name: &str) -> Option<ActivityFn> {
        self.activities.get(name).cloned()
    }

    pub(crate) fn register_with_auto_heartbeat<F, Fut>(&mut self, name: &str, f: F)
    where
        F: Fn(ActivityContext, Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ActivityOutput> + Send + 'static,
    {
        self.register(name, move |ctx, input| {
            let activity = f(ctx.clone(), input);
            async move {
                let interval = ctx.heartbeat_timeout / 2;
                if interval.is_zero() {
                    return activity.await;
                }
                tokio::select! {
                    output = activity => output,
                    () = auto_heartbeat(&ctx, interval) => Err(ActivityFailure::Canceled),
                }
            }
        });
    }
}

async fn auto_heartbeat(ctx: &ActivityContext, interval: Duration) {
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while !ctx.is_cancelled() {
        ticks.tick().await;
        let result = tokio::time::timeout(interval, ctx.record_heartbeat(None)).await;
        match result {
            Ok(Err(status)) if heartbeat_cancellation(&status) => return,
            Ok(Err(status)) => eprintln!("activity auto heartbeat failed: {status}"),
            _ => {}
        }
    }
}

#[derive(Clone, Debug)]
pub struct ActivityPollerOptions {
    pub domain: String,
    pub task_list: String,
    pub identity: String,
}

#[derive(Clone)]
pub struct ActivityWorker {
    client: CadenceClient,
    registry: Arc<ActivityRegistry>,
    options: ActivityPollerOptions,
    poll_limit: Option<Arc<Semaphore>>,
}

impl ActivityWorker {
    pub fn new(
        client: CadenceClient,
        registry: Arc<ActivityRegistry>,
        options: ActivityPollerOptions,
    ) -> Self {
        Self {
            client,
            registry,
            options,
            poll_limit: None,
        }
    }

    pub(crate) fn with_poll_limit(mut self, limit: Arc<Semaphore>) -> Self {
        self.poll_limit = Some(limit);
        self
    }

    /// Poll and run one activity task. Returns `true` when a task was handled.
    pub async fn poll_and_process(&mut self) -> anyhow::Result<bool> {
        self.process_next(None).await
    }

    async fn process_next(
        &mut self,
        mut drain_stop: Option<&mut watch::Receiver<bool>>,
    ) -> anyhow::Result<bool> {
        let poll = poll_with_limit(
            self.poll_limit.as_deref(),
            self.client.poll_activity_task(
                self.options.domain.clone(),
                self.options.task_list.clone(),
                self.options.identity.clone(),
            ),
        );
        let task = if let Some(stop) = drain_stop.as_deref_mut() {
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => return Ok(false),
                result = poll => result?,
            }
        } else {
            poll.await?
        };
        if task.task_token.is_empty() {
            return Ok(false);
        }
        let name = task.activity_type.clone().unwrap_or_default().name;
        let execution = task.workflow_execution.clone().unwrap_or_default();
        let ctx = ActivityContext {
            info: ActivityInfo {
                activity_id: task.activity_id.clone(),
                activity_type: name.clone(),
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                workflow_type: task
                    .workflow_type
                    .as_ref()
                    .map(|t| t.name.clone())
                    .unwrap_or_default(),
                workflow_domain: task.workflow_domain.clone(),
                attempt: task.attempt,
                heartbeat_details: task.heartbeat_details.clone().map(|p| p.data),
            },
            client: self.client.clone(),
            task_token: task.task_token.clone(),
            identity: self.options.identity.clone(),
            cancel: watch::channel(false).0,
            deadline: activity_remaining(&task, SystemTime::now())
                .and_then(|remaining| Instant::now().checked_add(remaining)),
            heartbeat_timeout: task
                .heartbeat_timeout
                .and_then(|timeout| Duration::try_from(timeout).ok())
                .unwrap_or_default(),
        };
        let input = task.input.clone().map(|p| p.data).unwrap_or_default();
        let output = match self.registry.get(&name) {
            Some(f) => {
                // A panicking activity fails the attempt like Go's recover.
                match tokio::spawn(f(ctx.clone(), input)).await {
                    Ok(o) => o,
                    Err(e) => Err(ActivityFailure::Failed {
                        reason: super::core::REASON_PANIC.to_owned(),
                        details: super::converter::encode(&e.to_string()).unwrap_or_default(),
                    }),
                }
            }
            None => Err(ActivityFailure::generic(format!(
                "unable to find activityType={name}"
            ))),
        };
        if ctx.remaining_time().is_some_and(|left| left.is_zero()) {
            // The server owns timeout history and any retry of this attempt.
            return Ok(true);
        }
        let report = self.report(task.task_token, output);
        if let Some(stop) = drain_stop {
            // Daemon shutdown leaves the attempt for server redelivery.
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => {},
                () = report => {},
            }
        } else {
            report.await;
        }
        Ok(true)
    }

    /// Report the outcome, retrying transient transport errors a few times.
    async fn report(&mut self, token: Vec<u8>, output: ActivityOutput) {
        for attempt in 0..5u64 {
            let identity = self.options.identity.clone();
            let r = match &output {
                Ok(result) => self
                    .client
                    .complete_activity_task(
                        token.clone(),
                        result.clone().map(|data| pb::Payload { data }),
                        identity,
                    )
                    .await
                    .map(|_| ()),
                Err(ActivityFailure::Failed { reason, details }) => self
                    .client
                    .fail_activity_task(
                        token.clone(),
                        Some(pb::Failure {
                            reason: reason.clone(),
                            details: details.clone(),
                            options: None,
                        }),
                        None,
                        identity,
                    )
                    .await
                    .map(|_| ()),
                Err(ActivityFailure::Canceled) => {
                    self.client
                        .cancel_activity_task(token.clone(), None, identity)
                        .await
                }
                Err(ActivityFailure::CanceledWith(details)) => {
                    self.client
                        .cancel_activity_task(
                            token.clone(),
                            Some(pb::Payload {
                                data: details.clone(),
                            }),
                            identity,
                        )
                        .await
                }
            };
            match r {
                Ok(()) => return,
                // The server no longer knows the task (timed out, completed).
                Err(s) if s.code() == tonic::Code::NotFound => return,
                Err(_) => tokio::time::sleep(Duration::from_millis(100 * (attempt + 1))).await,
            }
        }
    }

    pub async fn run(self, stop: watch::Receiver<bool>) {
        self.run_loop(stop, false).await;
    }

    /// The task-list scavenger observes shutdown and joins its storage jobs.
    pub(crate) async fn run_draining(self, stop: watch::Receiver<bool>) {
        self.run_loop(stop, true).await;
    }

    async fn run_loop(mut self, mut stop: watch::Receiver<bool>, drain: bool) {
        let mut last_err = String::new();
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return;
            }
            let result = if drain {
                self.process_next(Some(&mut stop)).await
            } else {
                tokio::select! {
                    _ = stop.wait_for(|stopped| *stopped) => return,
                    result = self.poll_and_process() => result,
                }
            };
            if let Err(err) = result {
                // Go SDK logs poll failures; log each distinct error once.
                let msg = format!("{err:#}");
                if msg != last_err {
                    eprintln!(
                        "activity poll error on {}/{}: {msg}",
                        self.options.domain, self.options.task_list
                    );
                    last_err = msg;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn activity_context_wakes_waiters_on_cancellation_or_deadline() {
        let mut ctx = ActivityContext {
            info: ActivityInfo::default(),
            client: CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
            task_token: Vec::new(),
            identity: String::new(),
            cancel: watch::channel(false).0,
            heartbeat_timeout: Duration::ZERO,
            deadline: None,
        };
        let waiting = tokio::spawn({
            let ctx = ctx.clone();
            async move { ctx.done().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        ctx.cancel.send_replace(true);
        assert_eq!(waiting.await.unwrap(), "context canceled");

        ctx.cancel = watch::channel(false).0;
        ctx.deadline = Some(Instant::now());
        assert_eq!(ctx.done().await, "context deadline exceeded");
    }

    #[tokio::test]
    async fn activity_frontend_call_carries_the_budget_and_observes_cancellation() {
        let ctx = ActivityContext {
            info: ActivityInfo::default(),
            client: CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
            task_token: Vec::new(),
            identity: String::new(),
            cancel: watch::channel(false).0,
            heartbeat_timeout: Duration::ZERO,
            deadline: Some(Instant::now() + Duration::from_secs(1)),
        };
        assert!(ctx
            .frontend_request(())
            .metadata()
            .contains_key("grpc-timeout"));
        let pending = ctx.frontend_call(std::future::pending::<Result<(), tonic::Status>>());
        let cancel = async {
            tokio::task::yield_now().await;
            ctx.cancel.send_replace(true);
        };
        let (result, ()) = tokio::join!(pending, cancel);
        assert_eq!(result.unwrap_err().code(), tonic::Code::Cancelled);
    }

    #[test]
    fn generic_activity_failure_preserves_raw_go_details() {
        assert_eq!(
            ActivityFailure::generic("error with \"quotes\"\n"),
            ActivityFailure::Failed {
                reason: REASON_GENERIC.to_owned(),
                details: b"error with \"quotes\"\n".to_vec(),
            }
        );
    }

    #[test]
    fn deadline_uses_the_current_attempt_and_earlier_timeout() {
        let time = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let timeout = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
        let mut task = pb::PollForActivityTaskResponse {
            scheduled_time: time(10),
            scheduled_time_of_this_attempt: time(100),
            started_time: time(105),
            schedule_to_close_timeout: timeout(12),
            start_to_close_timeout: timeout(10),
            ..Default::default()
        };
        let now = UNIX_EPOCH + Duration::from_secs(107);
        assert_eq!(activity_remaining(&task, now), Some(Duration::from_secs(5)));
        task.start_to_close_timeout = timeout(4);
        assert_eq!(activity_remaining(&task, now), Some(Duration::from_secs(2)));
        task.start_to_close_timeout = timeout(1);
        assert_eq!(activity_remaining(&task, now), Some(Duration::ZERO));
    }
}
