//! Port of Go `service/matching/semaphore/task_writer.go`.
//!
//! One writer task per bucket assigns task ids from fixed-size `range_id` blocks and writes
//! batches to `semaphore_tasks`.
use cadence_common::ExponentialRetryPolicy;
use cadence_persistence::semaphore_tasks::{SemaphoreTask, SemaphoreTaskDb, SemaphoreTaskError};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

/// Go `taskIDRangeSize`: ids reserved by one range_id.
pub const TASK_ID_RANGE_SIZE: i64 = 100_000;
/// Go `taskAppendBufferSize`: appends that can wait before `append_task` blocks.
pub const TASK_APPEND_BUFFER_SIZE: usize = 100;
/// Go `maxTaskWriteBatchSize`.
pub const MAX_TASK_WRITE_BATCH_SIZE: usize = 100;

/// Go `taskIDBlock`, inclusive on both ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskIdBlock {
    pub start: i64,
    pub end: i64,
}

/// Go `rangeIDToTaskIDBlock`.
pub fn range_id_to_task_id_block(range_id: i64, range_size: i64) -> TaskIdBlock {
    TaskIdBlock {
        start: (range_id - 1) * range_size + 1,
        end: range_id * range_size,
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum WriterError {
    /// Go `ErrNotReady`: the writer is stopped or stopping.
    #[error("semaphore bucket is not ready")]
    NotReady,
    /// The caller gave up. The write may still land; the reader grants it as usual.
    #[error("append cancelled by caller")]
    Cancelled,
    #[error(transparent)]
    Persistence(Arc<SemaphoreTaskError>),
}

impl WriterError {
    pub fn is_condition_failed(&self) -> bool {
        matches!(self, WriterError::Persistence(e) if matches!(**e, SemaphoreTaskError::ConditionFailed(_)))
    }
}

/// Go `common.CreatePersistenceRetryPolicy` (50ms initial, x2, 10s cap, 30s expiration).
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub initial: Duration,
    pub max_interval: Duration,
    pub expiration: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(50),
            max_interval: Duration::from_secs(10),
            expiration: Duration::from_secs(30),
        }
    }
}

/// What the consumer starts from after a successful claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimedBucket {
    pub ack_level: i64,
    pub max_read_level: i64,
}

struct WriteRequest {
    task: SemaphoreTask,
    resp: oneshot::Sender<Result<(), WriterError>>,
}

struct Inner {
    db: Arc<SemaphoreTaskDb>,
    range_size: i64,
    retry: RetryPolicy,
    max_read_level: AtomicI64,
    stopped: AtomicBool,
    stop_tx: watch::Sender<bool>,
    fatal_tx: watch::Sender<bool>,
}

impl Inner {
    fn stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
    fn stop(&self) {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            self.stop_tx.send_replace(true);
        }
    }
    fn signal_fatal(&self) {
        self.fatal_tx.send_replace(true);
    }

    /// Go `claimWithRetry`: retries transient (internal) errors.
    async fn claim_with_retry(
        &self,
    ) -> Result<cadence_persistence::semaphore_tasks::BucketState, SemaphoreTaskError> {
        let started = tokio::time::Instant::now();
        let policy = ExponentialRetryPolicy::new(self.retry.initial)
            .with_maximum_interval(self.retry.max_interval)
            .with_expiration_interval(self.retry.expiration);
        let mut attempt = 0;
        loop {
            match self.db.claim().await {
                Err(SemaphoreTaskError::Internal(m)) => {
                    let delay = policy.compute_next_delay(
                        &mut rand::thread_rng(),
                        started.elapsed(),
                        attempt,
                    );
                    let Some(delay) = delay else {
                        return Err(SemaphoreTaskError::Internal(m));
                    };
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                }
                other => return other,
            }
        }
    }

    /// Go `handleErr`: a ConditionFailed means another host holds the bucket.
    fn handle_err(&self, r: Result<(), SemaphoreTaskError>) -> Result<(), WriterError> {
        match r {
            Ok(()) => Ok(()),
            Err(e) => {
                if matches!(e, SemaphoreTaskError::ConditionFailed(_)) {
                    tracing::info!(error = %e, "Stopping semaphore bucket due to persistence condition failure.");
                    self.signal_fatal();
                }
                Err(WriterError::Persistence(Arc::new(e)))
            }
        }
    }

    /// Go `allocTaskIDs`; claims a new range when the block runs out. Any renewal failure is fatal.
    async fn alloc_task_ids(
        &self,
        block: &mut TaskIdBlock,
        count: usize,
    ) -> Result<Vec<i64>, SemaphoreTaskError> {
        let mut ids = Vec::with_capacity(count);
        for _ in 0..count {
            if block.start > block.end {
                match self.claim_with_retry().await {
                    Ok(st) => *block = range_id_to_task_id_block(st.range_id, self.range_size),
                    Err(e) => {
                        self.signal_fatal();
                        return Err(e);
                    }
                }
            }
            ids.push(block.start);
            block.start += 1;
        }
        Ok(ids)
    }
}

/// Go `taskWriter`.
pub struct SemaphoreTaskWriter {
    inner: Arc<Inner>,
    append_tx: mpsc::Sender<WriteRequest>,
    pending: Mutex<Option<(mpsc::Receiver<WriteRequest>, TaskIdBlock)>>,
}

impl SemaphoreTaskWriter {
    pub fn new(db: Arc<SemaphoreTaskDb>) -> Self {
        Self::with_options(db, TASK_ID_RANGE_SIZE, RetryPolicy::default())
    }

    pub fn with_options(db: Arc<SemaphoreTaskDb>, range_size: i64, retry: RetryPolicy) -> Self {
        let (append_tx, rx) = mpsc::channel(TASK_APPEND_BUFFER_SIZE);
        Self {
            inner: Arc::new(Inner {
                db,
                range_size,
                retry,
                max_read_level: AtomicI64::new(0),
                stopped: AtomicBool::new(false),
                stop_tx: watch::channel(false).0,
                fatal_tx: watch::channel(false).0,
            }),
            append_tx,
            pending: Mutex::new(Some((rx, TaskIdBlock { start: 1, end: 0 }))),
        }
    }

    /// Go `claim`: takes the bucket (retrying transient errors) and returns the consumer's initial
    /// ack level and max read level. Call once, before `start`.
    pub async fn claim(&self) -> Result<ClaimedBucket, SemaphoreTaskError> {
        let st = self.inner.claim_with_retry().await?;
        let block = range_id_to_task_id_block(st.range_id, self.inner.range_size);
        let max_read_level = block.start - 1;
        self.inner
            .max_read_level
            .store(max_read_level, Ordering::SeqCst);
        if let Some(p) = self.pending.lock().unwrap().as_mut() {
            p.1 = block;
        }
        Ok(ClaimedBucket {
            ack_level: st.ack_level,
            max_read_level,
        })
    }

    /// Go `start`. Must run inside a tokio runtime, after `claim`. A second call is a no-op.
    pub fn start(&self) {
        if let Some((rx, block)) = self.pending.lock().unwrap().take() {
            tokio::spawn(write_loop(self.inner.clone(), rx, block));
        }
    }

    /// Go `stop`: signals without waiting. Later appends get `NotReady`.
    pub fn stop(&self) {
        self.inner.stop();
    }

    pub fn is_stopped(&self) -> bool {
        self.inner.stopped()
    }

    /// Fence/stop signal: becomes `true` once this host lost the bucket (fence loss or failed
    /// renewal). The writer only reports it; the owner stops the bucket.
    pub fn fatal_signal(&self) -> watch::Receiver<bool> {
        self.inner.fatal_tx.subscribe()
    }

    /// Becomes `true` once the writer is stopped.
    pub fn stop_signal(&self) -> watch::Receiver<bool> {
        self.inner.stop_tx.subscribe()
    }

    /// Go `getMaxReadLevel`: highest id written or attempted. The reader reads only up to it.
    pub fn max_read_level(&self) -> i64 {
        self.inner.max_read_level.load(Ordering::SeqCst)
    }

    /// Go `appendTask`. Dropping the future (caller cancellation) never blocks the writer; a write
    /// already queued still lands.
    pub async fn append_task(&self, task: &SemaphoreTask) -> Result<(), WriterError> {
        if self.inner.stopped() {
            return Err(WriterError::NotReady);
        }
        let (resp, mut rx) = oneshot::channel();
        let mut stop = self.inner.stop_tx.subscribe();
        let req = WriteRequest {
            task: task.clone(),
            resp,
        };
        tokio::select! {
            r = self.append_tx.send(req) => {
                if r.is_err() {
                    return Err(WriterError::NotReady);
                }
            }
            _ = stop.wait_for(|s| *s) => return Err(WriterError::NotReady),
        }
        let first = tokio::select! {
            r = &mut rx => Some(r),
            _ = stop.wait_for(|s| *s) => None,
        };
        match first {
            Some(r) => r.unwrap_or(Err(WriterError::NotReady)),
            // The writer may have answered just before it stopped.
            None => rx.try_recv().unwrap_or(Err(WriterError::NotReady)),
        }
    }

    /// `append_task` that gives up when `cancel` completes, like Go's `ctx.Done()`.
    pub async fn append_task_until<F: Future<Output = ()>>(
        &self,
        task: &SemaphoreTask,
        cancel: F,
    ) -> Result<(), WriterError> {
        tokio::select! {
            r = self.append_task(task) => r,
            _ = cancel => Err(WriterError::Cancelled),
        }
    }
}

impl Drop for SemaphoreTaskWriter {
    fn drop(&mut self) {
        self.inner.stop();
    }
}

async fn write_loop(
    inner: Arc<Inner>,
    mut rx: mpsc::Receiver<WriteRequest>,
    mut block: TaskIdBlock,
) {
    let mut stop = inner.stop_tx.subscribe();
    loop {
        let first = tokio::select! {
            r = rx.recv() => match r { Some(r) => r, None => break },
            _ = stop.wait_for(|s| *s) => break,
        };
        if inner.stopped() {
            break;
        }
        let mut reqs = vec![first];
        while reqs.len() < MAX_TASK_WRITE_BATCH_SIZE {
            match rx.try_recv() {
                Ok(r) => reqs.push(r),
                Err(_) => break,
            }
        }

        let ids = match inner.alloc_task_ids(&mut block, reqs.len()).await {
            Ok(ids) => ids,
            Err(e) => {
                tracing::error!(error = %e, "Semaphore task writer failed to allocate task ids");
                let err = inner.handle_err(Err(e)).unwrap_err();
                respond(reqs, Err(err));
                // Only a failed renewal gets here; stop now so pending appends do not each renew.
                inner.stop();
                continue;
            }
        };

        // Copies, so the callers' tasks are not changed.
        let tasks: Vec<SemaphoreTask> = reqs
            .iter()
            .zip(&ids)
            .map(|(r, id)| {
                let mut t = r.task.clone();
                t.task_id = *id;
                t
            })
            .collect();
        let res = inner.handle_err(inner.db.create_tasks(&tasks).await);
        if let Err(e) = &res {
            tracing::error!(error = %e, first = ids[0], last = ids[ids.len() - 1],
                "Semaphore task writer failed to write tasks");
        }
        // Moved even when the write failed: a timed-out write may have landed and the reader must
        // still read it. Ids that did not land read as empty.
        inner
            .max_read_level
            .store(*ids.last().unwrap(), Ordering::SeqCst);
        respond(reqs, res);
    }
}

fn respond(reqs: Vec<WriteRequest>, res: Result<(), WriterError>) {
    for r in reqs {
        // A caller that gave up has dropped its receiver; never wait on it.
        let _ = r.resp.send(res.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use cadence_persistence::semaphore_tasks::{
        BucketState, SemaphoreTaskBucket, SemaphoreTaskStore,
    };
    use std::collections::VecDeque;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct FakeState {
        claims: Vec<i64>,
        claim_results: VecDeque<Result<BucketState, SemaphoreTaskError>>,
        created: Vec<Vec<SemaphoreTask>>,
        create_results: VecDeque<Result<(), SemaphoreTaskError>>,
        next_range: i64,
    }

    #[derive(Default)]
    struct Fake {
        st: Mutex<FakeState>,
        gate: Mutex<Option<Arc<Notify>>>,
        entered: Notify,
    }
    impl std::fmt::Debug for Fake {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Fake")
        }
    }

    #[async_trait]
    impl SemaphoreTaskStore for Fake {
        async fn claim_bucket(
            &self,
            _: &SemaphoreTaskBucket,
            range_id: i64,
        ) -> Result<BucketState, SemaphoreTaskError> {
            let mut s = self.st.lock().unwrap();
            s.claims.push(range_id);
            if let Some(r) = s.claim_results.pop_front() {
                return r;
            }
            s.next_range += 1;
            Ok(BucketState {
                range_id: s.next_range,
                ack_level: 7,
            })
        }
        async fn get_bucket_state(
            &self,
            _: &SemaphoreTaskBucket,
        ) -> Result<BucketState, SemaphoreTaskError> {
            unimplemented!()
        }
        async fn update_bucket_state(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
            _: i64,
        ) -> Result<(), SemaphoreTaskError> {
            unimplemented!()
        }
        async fn create_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
            tasks: &[SemaphoreTask],
        ) -> Result<(), SemaphoreTaskError> {
            self.entered.notify_one();
            let gate = self.gate.lock().unwrap().take();
            if let Some(g) = gate {
                g.notified().await;
            }
            let mut s = self.st.lock().unwrap();
            s.created.push(tasks.to_vec());
            s.create_results.pop_front().unwrap_or(Ok(()))
        }
        async fn get_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
            _: i64,
            _: i32,
        ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
            unimplemented!()
        }
        async fn range_complete_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
            _: i64,
        ) -> Result<(), SemaphoreTaskError> {
            unimplemented!()
        }
        async fn get_tasks_count(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
        ) -> Result<i64, SemaphoreTaskError> {
            unimplemented!()
        }
    }

    fn task(n: i64) -> SemaphoreTask {
        SemaphoreTask {
            task_id: 0,
            workflow_id: format!("wf{n}"),
            run_id: "run".into(),
            hold_id: n,
            acquire_deadline: None,
            created_time: None,
        }
    }

    async fn setup(range_size: i64) -> (Arc<Fake>, Arc<SemaphoreTaskWriter>, ClaimedBucket) {
        let fake = Arc::new(Fake::default());
        let db = Arc::new(SemaphoreTaskDb::new(
            SemaphoreTaskBucket {
                domain_id: "d".into(),
                semaphore_name: "s".into(),
                bucket: 0,
            },
            fake.clone(),
        ));
        let retry = RetryPolicy {
            initial: Duration::from_millis(1),
            max_interval: Duration::from_millis(2),
            expiration: Duration::from_millis(20),
        };
        let w = Arc::new(SemaphoreTaskWriter::with_options(db, range_size, retry));
        let c = w.claim().await.unwrap();
        w.start();
        (fake, w, c)
    }

    #[test]
    fn range_blocks_are_fixed_size() {
        assert_eq!(
            range_id_to_task_id_block(1, 100_000),
            TaskIdBlock {
                start: 1,
                end: 100_000
            }
        );
        assert_eq!(
            range_id_to_task_id_block(3, 10),
            TaskIdBlock { start: 21, end: 30 }
        );
    }

    #[tokio::test]
    async fn claim_reports_initial_levels_and_append_assigns_ids() {
        let (fake, w, c) = setup(10).await;
        assert_eq!(
            c,
            ClaimedBucket {
                ack_level: 7,
                max_read_level: 0
            }
        );
        let t = task(1);
        w.append_task(&t).await.unwrap();
        w.append_task(&t).await.unwrap();
        assert_eq!(t.task_id, 0, "caller task is unchanged");
        assert_eq!(w.max_read_level(), 2);
        let s = fake.st.lock().unwrap();
        let ids: Vec<i64> = s.created.iter().flatten().map(|t| t.task_id).collect();
        assert_eq!(ids, vec![1, 2]);
    }

    #[tokio::test]
    async fn renews_range_when_block_runs_out() {
        let (fake, w, _) = setup(2).await;
        for i in 0..3 {
            w.append_task(&task(i)).await.unwrap();
        }
        assert_eq!(w.max_read_level(), 3);
        // First claim passes 0, renewal passes the held range id.
        assert_eq!(fake.st.lock().unwrap().claims, vec![0, 1]);
    }

    #[tokio::test]
    async fn failed_renewal_signals_fatal_and_stops() {
        let (fake, w, _) = setup(1).await;
        w.append_task(&task(1)).await.unwrap();
        fake.st
            .lock()
            .unwrap()
            .claim_results
            .push_back(Err(SemaphoreTaskError::ConditionFailed("fenced".into())));
        let e = w.append_task(&task(2)).await.unwrap_err();
        assert!(e.is_condition_failed());
        assert!(*w.fatal_signal().borrow());
        assert!(w.is_stopped());
        assert!(matches!(
            w.append_task(&task(3)).await,
            Err(WriterError::NotReady)
        ));
    }

    #[tokio::test]
    async fn renewal_retries_transient_then_fatal_after_expiry() {
        let (fake, w, _) = setup(1).await;
        w.append_task(&task(1)).await.unwrap();
        {
            let mut s = fake.st.lock().unwrap();
            for _ in 0..1000 {
                s.claim_results
                    .push_back(Err(SemaphoreTaskError::Internal("down".into())));
            }
        }
        let e = w.append_task(&task(2)).await.unwrap_err();
        assert!(matches!(e, WriterError::Persistence(_)));
        assert!(*w.fatal_signal().borrow());
        assert!(fake.st.lock().unwrap().claims.len() > 2);
    }

    #[tokio::test]
    async fn write_condition_failure_signals_fatal() {
        let (fake, w, _) = setup(10).await;
        fake.st
            .lock()
            .unwrap()
            .create_results
            .push_back(Err(SemaphoreTaskError::ConditionFailed("lost".into())));
        let e = w.append_task(&task(1)).await.unwrap_err();
        assert!(e.is_condition_failed());
        assert!(*w.fatal_signal().borrow());
    }

    #[tokio::test]
    async fn ambiguous_write_failure_still_advances_read_level() {
        let (fake, w, _) = setup(10).await;
        fake.st
            .lock()
            .unwrap()
            .create_results
            .push_back(Err(SemaphoreTaskError::Internal("timeout".into())));
        assert!(w.append_task(&task(1)).await.is_err());
        assert_eq!(w.max_read_level(), 1);
        assert!(!*w.fatal_signal().borrow());
        w.append_task(&task(2)).await.unwrap();
        assert_eq!(w.max_read_level(), 2);
    }

    #[tokio::test]
    async fn cancelled_caller_does_not_block_and_write_settles() {
        let (fake, w, _) = setup(10).await;
        let gate = Arc::new(Notify::new());
        *fake.gate.lock().unwrap() = Some(gate.clone());
        let r = w
            .append_task_until(&task(1), async {
                fake.entered.notified().await;
            })
            .await;
        assert!(matches!(r, Err(WriterError::Cancelled)));
        assert_eq!(w.max_read_level(), 0);
        gate.notify_one();
        w.append_task(&task(2)).await.unwrap();
        assert_eq!(w.max_read_level(), 2);
        assert_eq!(fake.st.lock().unwrap().created.len(), 2);
    }

    #[tokio::test]
    async fn queued_appends_are_batched() {
        let (fake, w, _) = setup(1_000).await;
        let gate = Arc::new(Notify::new());
        *fake.gate.lock().unwrap() = Some(gate.clone());
        let mut hs = vec![];
        for i in 0..6 {
            let w = w.clone();
            hs.push(tokio::spawn(async move { w.append_task(&task(i)).await }));
            if i == 0 {
                fake.entered.notified().await;
            }
        }
        // Let the other five reach the queue while the first write is held.
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        for h in hs {
            h.await.unwrap().unwrap();
        }
        let s = fake.st.lock().unwrap();
        let sizes: Vec<usize> = s.created.iter().map(|b| b.len()).collect();
        assert_eq!(sizes, vec![1, 5]);
        let ids: Vec<i64> = s.created.iter().flatten().map(|t| t.task_id).collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5, 6]);
    }

    #[tokio::test]
    async fn batch_never_exceeds_max_and_queue_is_bounded() {
        let (fake, w, _) = setup(1_000_000).await;
        let gate = Arc::new(Notify::new());
        *fake.gate.lock().unwrap() = Some(gate.clone());
        let mut hs = vec![];
        for i in 0..250 {
            let w = w.clone();
            hs.push(tokio::spawn(async move { w.append_task(&task(i)).await }));
            if i == 0 {
                fake.entered.notified().await;
            }
        }
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        for h in hs {
            h.await.unwrap().unwrap();
        }
        let s = fake.st.lock().unwrap();
        assert!(s
            .created
            .iter()
            .all(|b| b.len() <= MAX_TASK_WRITE_BATCH_SIZE));
        assert_eq!(s.created.iter().map(|b| b.len()).sum::<usize>(), 250);
        assert_eq!(w.max_read_level(), 250);
    }

    #[tokio::test]
    async fn stop_rejects_appends_and_signals() {
        let (_fake, w, _) = setup(10).await;
        let mut sig = w.stop_signal();
        w.stop();
        w.stop();
        assert!(sig.wait_for(|s| *s).await.is_ok());
        assert!(matches!(
            w.append_task(&task(1)).await,
            Err(WriterError::NotReady)
        ));
    }
}
