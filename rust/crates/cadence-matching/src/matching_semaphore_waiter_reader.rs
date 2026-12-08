//! Matching's fenced semaphore waiter consumer.
use async_trait::async_trait;
use cadence_common::ack_manager::AckManager;
use cadence_persistence::semaphore_tasks::{SemaphoreTask, SemaphoreTaskDb, SemaphoreTaskError};
use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch, Mutex, Notify},
    task::{JoinHandle, JoinSet},
    time::{sleep, sleep_until, Instant},
};

const BUFFER_SIZE: usize = 100;
const READ_RANGE: i64 = 50_000;
const MAX_READ_WINDOWS: usize = 10;
const GC_INTERVAL: Duration = Duration::from_secs(10);
const READ_RETRY_DELAY: Duration = Duration::from_secs(1);

#[async_trait]
pub trait WaiterExecutor: Send + Sync {
    /// A positive token needs a History callback. Zero means the waiter expired
    /// without a token. None means dispatch stopped and the waiter stays pending.
    async fn grant(&self, task: &SemaphoreTask, shutdown: watch::Receiver<bool>) -> Option<i32>;
    /// False leaves the waiter pending for the next bucket manager.
    async fn record(
        &self,
        task: &SemaphoreTask,
        token_id: i32,
        shutdown: watch::Receiver<bool>,
    ) -> bool;
    /// The ack timer also wakes a grant waiting for a free token.
    fn signal_grant(&self);
}

pub struct WaiterReaderConfig {
    pub initial_ack: i64,
    pub max_read_level: Arc<dyn Fn() -> i64 + Send + Sync>,
    pub ack_interval: Arc<dyn Fn() -> Duration + Send + Sync>,
}

struct ReaderState {
    ack: AckManager,
    outstanding_grants: AtomicI64,
    read: Notify,
    gc: Notify,
}

pub struct WaiterReader {
    state: Arc<ReaderState>,
    max_read_level: Arc<dyn Fn() -> i64 + Send + Sync>,
    shutdown: watch::Sender<bool>,
    done: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for WaiterReader {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

impl WaiterReader {
    pub fn start(
        db: Arc<SemaphoreTaskDb>,
        executor: Arc<dyn WaiterExecutor>,
        config: WaiterReaderConfig,
    ) -> Self {
        let state = Arc::new(ReaderState {
            ack: AckManager::default(),
            outstanding_grants: AtomicI64::new(0),
            read: Notify::new(),
            gc: Notify::new(),
        });
        state.ack.set_ack_level(config.initial_ack);
        let (shutdown, _) = watch::channel(false);
        let done = tokio::spawn(run(
            db,
            executor,
            state.clone(),
            shutdown.clone(),
            WaiterReaderConfig {
                initial_ack: config.initial_ack,
                max_read_level: config.max_read_level.clone(),
                ack_interval: config.ack_interval,
            },
        ));
        Self {
            state,
            max_read_level: config.max_read_level,
            shutdown,
            done: Mutex::new(Some(done)),
        }
    }

    pub fn signal(&self) {
        self.state.read.notify_one();
    }

    pub fn has_waiting_tasks(&self) -> bool {
        let (read, _, backlog) = self.state.ack.levels();
        read < (self.max_read_level)()
            || backlog > self.state.outstanding_grants.load(Ordering::SeqCst)
    }

    /// Also changes to true when the reader loses the persistence fence.
    pub fn stopped(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub fn signal_stop(&self) {
        self.shutdown.send_replace(true);
    }

    pub async fn stop(&self) {
        self.signal_stop();
        let mut done = self.done.lock().await;
        if let Some(task) = done.as_mut() {
            let _ = task.await;
            *done = None;
        }
    }
}

async fn run(
    db: Arc<SemaphoreTaskDb>,
    executor: Arc<dyn WaiterExecutor>,
    state: Arc<ReaderState>,
    shutdown: watch::Sender<bool>,
    config: WaiterReaderConfig,
) {
    let (sender, receiver) = mpsc::channel(BUFFER_SIZE);
    state.read.notify_one();
    let mut gc = WaiterGc::default();
    let pump = read_pump(
        &db,
        &state,
        &shutdown,
        executor.as_ref(),
        &config,
        sender,
        &mut gc,
    );
    let dispatch = dispatch_waiters(&state, &shutdown, executor.clone(), receiver);
    tokio::join!(pump, dispatch);
    if persist_ack(&db, &state).await {
        gc.run(&db, state.ack.levels().1, true).await;
    }
}

#[derive(Default)]
struct WaiterGc {
    ack: i64,
    last_attempt: Option<Instant>,
}

impl WaiterGc {
    async fn run(&mut self, db: &SemaphoreTaskDb, ack: i64, force: bool) {
        if ack <= self.ack
            || (!force
                && self
                    .last_attempt
                    .is_some_and(|last| last.elapsed() <= GC_INTERVAL))
        {
            return;
        }
        self.last_attempt = Some(Instant::now());
        if db.complete_tasks_up_to(ack).await.is_ok() {
            self.ack = ack;
        }
    }
}

async fn persist_ack(db: &SemaphoreTaskDb, state: &ReaderState) -> bool {
    let (_, ack, _) = state.ack.levels();
    match db.update_ack_level(ack).await {
        Ok(()) => true,
        Err(SemaphoreTaskError::ConditionFailed(error)) => {
            tracing::info!(%error, "Stopping semaphore bucket due to persistence condition failure");
            false
        }
        Err(error) => {
            tracing::error!(%error, "Semaphore task reader failed to save the ack level");
            true
        }
    }
}

async fn read_pump(
    db: &SemaphoreTaskDb,
    state: &ReaderState,
    shutdown: &watch::Sender<bool>,
    executor: &dyn WaiterExecutor,
    config: &WaiterReaderConfig,
    sender: mpsc::Sender<SemaphoreTask>,
    gc: &mut WaiterGc,
) {
    let mut stopped = shutdown.subscribe();
    let mut next_save = Instant::now() + (config.ack_interval)();
    loop {
        tokio::select! {
            biased;
            _ = stopped_signal(&mut stopped) => break,
            _ = sleep_until(next_save) => {
                if !persist_ack(db, state).await {
                    break;
                }
                state.read.notify_one();
                executor.signal_grant();
                next_save = Instant::now() + (config.ack_interval)();
            }
            _ = state.gc.notified() => gc.run(db, state.ack.levels().1, false).await,
            _ = state.read.notified() => {
                let read = read_waiters(db, state, (config.max_read_level)(), &sender);
                match tokio::select! {
                    _ = stopped_signal(&mut stopped) => break,
                    result = read => result,
                } {
                    Ok(true) => state.read.notify_one(),
                    Ok(false) => {}
                    Err(SemaphoreTaskError::ConditionFailed(error)) => {
                        tracing::error!(%error, "Semaphore task reader read a task out of order");
                        break;
                    }
                    Err(error) => {
                        tracing::error!(%error, "Semaphore task reader failed to read tasks");
                        tokio::select! {
                            _ = stopped_signal(&mut stopped) => break,
                            _ = sleep(READ_RETRY_DELAY) => state.read.notify_one(),
                        }
                    }
                }
            }
        }
    }
    shutdown.send_replace(true);
}

async fn stopped_signal(stopped: &mut watch::Receiver<bool>) {
    let _ = stopped.wait_for(|stop| *stop).await;
}

async fn read_waiters(
    db: &SemaphoreTaskDb,
    state: &ReaderState,
    max_read: i64,
    sender: &mpsc::Sender<SemaphoreTask>,
) -> Result<bool, SemaphoreTaskError> {
    let room = sender.capacity();
    if room == 0 || sender.is_closed() {
        return Ok(false);
    }
    let (initial_read, _, _) = state.ack.levels();
    let mut read = initial_read;
    for _ in 0..MAX_READ_WINDOWS {
        if read >= max_read {
            break;
        }
        let upper = read.saturating_add(READ_RANGE).min(max_read);
        let tasks = db.get_tasks(read, upper, room as i32).await?;
        if !tasks.is_empty() {
            for task in tasks {
                state
                    .ack
                    .read_item(task.task_id)
                    .map_err(SemaphoreTaskError::ConditionFailed)?;
                if sender.send(task).await.is_err() {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        read = upper;
    }
    state.ack.set_read_level(read);
    if state.ack.levels().1 == initial_read {
        state.ack.set_ack_level(read);
    }
    Ok(read < max_read)
}

async fn dispatch_waiters(
    state: &Arc<ReaderState>,
    shutdown: &watch::Sender<bool>,
    executor: Arc<dyn WaiterExecutor>,
    mut receiver: mpsc::Receiver<SemaphoreTask>,
) {
    let mut stopped = shutdown.subscribe();
    let mut grants = JoinSet::new();
    loop {
        let task = tokio::select! {
            biased;
            _ = stopped.wait_for(|stop| *stop) => break,
            Some(result) = grants.join_next(), if !grants.is_empty() => {
                if let Err(error) = result {
                    tracing::error!(%error, "Semaphore grant callback failed");
                    break;
                }
                continue;
            }
            task = receiver.recv() => match task {
                Some(task) => task,
                None => break,
            },
        };
        state.read.notify_one();
        match executor.grant(&task, stopped.clone()).await {
            Some(0) => {
                state.ack.ack_item(task.task_id);
                state.gc.notify_one();
            }
            Some(token_id) => {
                state.outstanding_grants.fetch_add(1, Ordering::SeqCst);
                let state = state.clone();
                let executor = executor.clone();
                let stopped = stopped.clone();
                grants.spawn(async move {
                    let recorded = executor.record(&task, token_id, stopped).await;
                    state.outstanding_grants.fetch_sub(1, Ordering::SeqCst);
                    if recorded {
                        state.ack.ack_item(task.task_id);
                        state.gc.notify_one();
                    }
                });
            }
            None => break,
        }
    }
    shutdown.send_replace(true);
    while let Some(result) = grants.join_next().await {
        if let Err(error) = result {
            tracing::error!(%error, "Semaphore grant callback failed during shutdown");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct Executor {
        first_started: Notify,
        finish_first: Notify,
        second_recorded: Notify,
    }

    #[async_trait]
    impl WaiterExecutor for Executor {
        async fn grant(&self, task: &SemaphoreTask, _: watch::Receiver<bool>) -> Option<i32> {
            Some(task.task_id as i32)
        }

        async fn record(
            &self,
            task: &SemaphoreTask,
            _: i32,
            mut shutdown: watch::Receiver<bool>,
        ) -> bool {
            if task.task_id == 1 {
                self.first_started.notify_one();
                tokio::select! {
                    _ = shutdown.wait_for(|stop| *stop) => false,
                    _ = self.finish_first.notified() => true,
                }
            } else {
                self.second_recorded.notify_one();
                true
            }
        }

        fn signal_grant(&self) {}
    }

    #[tokio::test]
    async fn slow_history_callback_does_not_block_later_grants_or_advance_ack_past_it() {
        let state = Arc::new(ReaderState {
            ack: AckManager::default(),
            outstanding_grants: AtomicI64::new(0),
            read: Notify::new(),
            gc: Notify::new(),
        });
        state.ack.set_ack_level(0);
        let (shutdown, _) = watch::channel(false);
        let (send, receive) = mpsc::channel(BUFFER_SIZE);
        let executor = Arc::new(Executor::default());
        let dispatcher = {
            let state = state.clone();
            let shutdown = shutdown.clone();
            let executor = executor.clone();
            tokio::spawn(async move {
                dispatch_waiters(&state, &shutdown, executor, receive).await;
            })
        };
        for task_id in [1, 2] {
            state.ack.read_item(task_id).unwrap();
            send.send(SemaphoreTask {
                task_id,
                workflow_id: format!("wf-{task_id}"),
                run_id: "run".into(),
                hold_id: 5,
                acquire_deadline: None,
                created_time: None,
            })
            .await
            .unwrap();
        }
        executor.first_started.notified().await;
        executor.second_recorded.notified().await;
        state.gc.notified().await;
        assert_eq!(state.ack.levels(), (2, 0, 1));
        executor.finish_first.notify_one();
        state.gc.notified().await;
        assert_eq!(state.ack.levels(), (2, 2, 0));
        shutdown.send_replace(true);
        dispatcher.await.unwrap();
    }
}
