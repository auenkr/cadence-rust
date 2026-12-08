use crate::{
    matching_history::{
        missing_execution, start_error_kind, MatchingHistoryClient, StartErrorKind,
    },
    matching_semaphore_manager_native::{Manager, ManagerError},
    matching_semaphore_waiter_reader::WaiterExecutor,
};
use async_trait::async_trait;
use cadence_common::{
    backoff::NO_INTERVAL,
    go_string::GoString,
    semaphore_bytes::{encode, OwnerBytes},
    ExponentialRetryPolicy, Retrier,
};
use cadence_persistence::{
    matching_blob::TaskDataBytes, matching_native_task_store::AllocatedTaskBytes,
    semaphore_tasks::SemaphoreTask, semaphores_native::SemaphoreCallContext,
};
use cadence_proto::native as n;
use std::{
    future::{pending, Future},
    sync::{Arc, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{watch, Semaphore},
    time::{sleep, timeout_at, Instant},
};
use tonic::Status;

const TASK_CALL_TIMEOUT: Duration = Duration::from_secs(10);
const TOKEN_RETRY: Duration = Duration::from_secs(10);
const HISTORY_RETRY: Duration = Duration::from_secs(60);
const RELEASE_TIMEOUT: Duration = Duration::from_secs(300);
const HISTORY_CONCURRENCY: usize = 10;

pub(super) struct MatchingWaiterExecutor {
    manager: Weak<Manager>,
    history: MatchingHistoryClient,
    history_timeout: Arc<dyn Fn() -> Duration + Send + Sync>,
    calls: Semaphore,
}

impl MatchingWaiterExecutor {
    pub(super) fn new(
        manager: Weak<Manager>,
        history: MatchingHistoryClient,
        history_timeout: Arc<dyn Fn() -> Duration + Send + Sync>,
    ) -> Self {
        Self {
            manager,
            history,
            history_timeout,
            calls: Semaphore::new(HISTORY_CONCURRENCY),
        }
    }

    async fn call_history<T, F: Future<Output = Result<T, Status>> + Send>(
        &self,
        shutdown: &mut watch::Receiver<bool>,
        call: impl FnOnce(Instant) -> F + Send,
    ) -> Option<Result<T, Status>> {
        let _permit = until_stop(shutdown, self.calls.acquire()).await?.ok()?;
        let deadline = Instant::now() + (self.history_timeout)();
        until_stop(shutdown, call(deadline)).await
    }

    async fn release(
        &self,
        manager: &Manager,
        owner: &GoString,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Option<()> {
        let mut retries = retries(TOKEN_RETRY);
        let started = Instant::now();
        loop {
            let context = store_context(shutdown);
            let result = until_stop(
                shutdown,
                timeout_at(context.deadline.unwrap(), manager.release(owner, &context)),
            )
            .await?;
            if matches!(result, Ok(Ok(()))) {
                return Some(());
            }
            if started.elapsed() >= RELEASE_TIMEOUT {
                tracing::error!(
                    ?result,
                    "Semaphore grant loop gave up releasing a refused grant"
                );
                return Some(());
            }
            tracing::error!(
                ?result,
                "Semaphore grant loop failed to release a refused grant"
            );
            backoff(shutdown, &mut retries).await?;
        }
    }

    async fn refresh(
        &self,
        manager: &Manager,
        task: &SemaphoreTask,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Option<()> {
        let execution = AllocatedTaskBytes {
            task_id: task.task_id,
            data: TaskDataBytes {
                workflow_id: task.workflow_id.clone().into(),
                raw_run_id: Some(task.run_id.clone().into()),
                ..Default::default()
            },
        };
        let mut retries = retries(HISTORY_RETRY);
        loop {
            let execution = &execution;
            match self
                .call_history(shutdown, |deadline| async move {
                    self.history
                        .refresh_workflow_tasks_native_with_deadline(
                            &manager.identifier().domain_id,
                            execution,
                            Some(deadline),
                        )
                        .await
                })
                .await?
            {
                Ok(()) => return Some(()),
                Err(error) if missing_execution(&error) => return Some(()),
                Err(error) => {
                    tracing::error!(%error, "Semaphore grant loop failed to refresh a run's tasks");
                    backoff(shutdown, &mut retries).await?;
                }
            }
        }
    }
}

#[async_trait]
impl WaiterExecutor for MatchingWaiterExecutor {
    async fn grant(
        &self,
        task: &SemaphoreTask,
        mut shutdown: watch::Receiver<bool>,
    ) -> Option<i32> {
        let manager = self.manager.upgrade()?;
        let owner = owner(task);
        let mut retries = retries(TOKEN_RETRY);
        loop {
            let remaining = time_until_expiry(task);
            let context = store_context(&shutdown);
            let deadline = context.deadline.unwrap();
            if remaining == Some(Duration::ZERO) {
                let result = until_stop(
                    &mut shutdown,
                    timeout_at(deadline, manager.find_waiter_token(&owner, &context)),
                )
                .await?;
                if let Ok(Ok(token)) = result {
                    return Some(token);
                }
                tracing::error!(
                    ?result,
                    "Semaphore grant loop failed to look up an expired task"
                );
                backoff(&mut shutdown, &mut retries).await?;
                continue;
            }
            match until_stop(
                &mut shutdown,
                timeout_at(deadline, manager.try_acquire_token(&owner, &context)),
            )
            .await?
            {
                Ok(Ok(result)) if result.token_id > 0 => return Some(result.token_id),
                Ok(Ok(_)) => {
                    wait_for_grant_signal(&manager, &mut shutdown, remaining).await?;
                }
                Ok(Err(ManagerError::StaleCache)) => {
                    let reload = Duration::from_secs(1);
                    let wait = remaining.map_or(reload, |deadline| deadline.min(reload));
                    wait_for_grant_signal(&manager, &mut shutdown, Some(wait)).await?;
                }
                error => {
                    tracing::error!(?error, "Semaphore grant loop failed to grant a task");
                    backoff(&mut shutdown, &mut retries).await?;
                }
            }
        }
    }

    async fn record(
        &self,
        task: &SemaphoreTask,
        token_id: i32,
        mut shutdown: watch::Receiver<bool>,
    ) -> bool {
        let Some(manager) = self.manager.upgrade() else {
            return false;
        };
        let id = manager.identifier();
        let request = n::history::RecordSemaphoreAcquiredRequest {
            domain_id: id.domain_id.clone(),
            workflow_execution: Some(n::api::WorkflowExecution {
                workflow_id: task.workflow_id.clone().into(),
                run_id: task.run_id.clone().into(),
            }),
            initiated_id: task.hold_id,
            token_id,
            semaphore_name: id.semaphore_name.clone(),
        };
        let mut retries = retries(HISTORY_RETRY);
        loop {
            manager.mark_waiter_activity();
            let request = request.clone();
            let result = self
                .call_history(&mut shutdown, |deadline| async move {
                    self.history
                        .record_semaphore_acquired(request, deadline)
                        .await
                })
                .await;
            let error = match result {
                Some(Ok(())) => return true,
                Some(Err(error)) => error,
                None => return false,
            };
            match start_error_kind(&error) {
                StartErrorKind::Discard => {
                    return self
                        .release(&manager, &owner(task), &mut shutdown)
                        .await
                        .is_some();
                }
                StartErrorKind::InactiveDomain => {
                    if self
                        .release(&manager, &owner(task), &mut shutdown)
                        .await
                        .is_none()
                    {
                        return false;
                    }
                    return self.refresh(&manager, task, &mut shutdown).await.is_some();
                }
                StartErrorKind::Retry => {
                    tracing::error!(%error, "Semaphore grant loop failed to record a grant");
                    if backoff(&mut shutdown, &mut retries).await.is_none() {
                        return false;
                    }
                }
            }
        }
    }

    fn signal_grant(&self) {
        if let Some(manager) = self.manager.upgrade() {
            manager.grant_ready.notify_one();
        }
    }
}

fn owner(task: &SemaphoreTask) -> GoString {
    encode(&OwnerBytes {
        workflow_id: task.workflow_id.clone().into(),
        run_id: task.run_id.clone().into(),
        hold_id: task.hold_id,
    })
}

fn store_context(shutdown: &watch::Receiver<bool>) -> SemaphoreCallContext {
    SemaphoreCallContext {
        deadline: Some(Instant::now() + TASK_CALL_TIMEOUT),
        cancelled: Some(shutdown.clone()),
        dropped: None,
    }
}

fn time_until_expiry(task: &SemaphoreTask) -> Option<Duration> {
    let deadline = task.acquire_deadline?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let now_nanos = i128::try_from(now.as_nanos()).unwrap_or(i128::MAX);
    let deadline_nanos = i128::from(deadline.timestamp()) * 1_000_000_000
        + i128::from(deadline.timestamp_subsec_nanos());
    let remaining = deadline_nanos.saturating_sub(now_nanos).max(0);
    Some(Duration::from_nanos(
        u64::try_from(remaining).unwrap_or(u64::MAX),
    ))
}

fn retries(maximum: Duration) -> Retrier {
    Retrier::new(
        ExponentialRetryPolicy::new(Duration::from_millis(100))
            .with_maximum_interval(maximum)
            .with_expiration_interval(NO_INTERVAL),
    )
}

async fn backoff(shutdown: &mut watch::Receiver<bool>, retry: &mut Retrier) -> Option<()> {
    let delay = retry.next_backoff(&mut rand::thread_rng())?;
    until_stop(shutdown, sleep(delay)).await
}

async fn wait_for_grant_signal(
    manager: &Manager,
    shutdown: &mut watch::Receiver<bool>,
    delay: Option<Duration>,
) -> Option<()> {
    until_stop(shutdown, async {
        tokio::select! {
            _ = manager.grant_ready.notified() => {}
            _ = async {
                match delay {
                    Some(delay) => sleep(delay).await,
                    None => pending().await,
                }
            } => {}
        }
    })
    .await
}

async fn until_stop<T>(
    shutdown: &mut watch::Receiver<bool>,
    operation: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = shutdown.wait_for(|stop| *stop) => None,
        result = operation => Some(result),
    }
}
