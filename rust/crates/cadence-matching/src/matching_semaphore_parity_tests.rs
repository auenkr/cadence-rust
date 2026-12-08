//! Go semaphore_manager_test.go parity cases. Scripted persistence deliberately
//! panics on unexpected reads/writes, so retry counts and request fields matter.
use super::*;
use cadence_persistence::{SemaphoreBucketPage, SemaphoreError, SemaphoreMetadata};
use std::collections::{HashSet, VecDeque};
use tokio::sync::Notify;

#[derive(Debug)]
struct ScriptStore {
    /// The first scan page, or the error that scan returns.
    rows: Mutex<Option<Result<Vec<SemaphoreRow>, AcquireError>>>,
    /// Every page after the first, in scan order.
    later_pages: Mutex<VecDeque<Vec<SemaphoreRow>>>,
    grants: Mutex<VecDeque<Result<GrantOutcome, AcquireError>>>,
    reads: Mutex<VecDeque<Result<String, AcquireError>>>,
    writes: Mutex<Vec<(i32, String)>>,
    read_tokens: Mutex<Vec<i32>>,
    scans: std::sync::atomic::AtomicUsize,
    next_page_index: std::sync::atomic::AtomicUsize,
    block_scan: std::sync::atomic::AtomicBool,
    /// Delay before every grant write returns, to let a caller's deadline pass mid-write.
    write_delay: std::time::Duration,
    scanning: Notify,
    finish_scan: Notify,
}

impl ScriptStore {
    fn new(rows: Vec<SemaphoreRow>, grants: Vec<Result<GrantOutcome, AcquireError>>) -> Arc<Self> {
        Self::with_pages(vec![rows], grants)
    }

    fn with_pages(
        pages: Vec<Vec<SemaphoreRow>>,
        grants: Vec<Result<GrantOutcome, AcquireError>>,
    ) -> Arc<Self> {
        let mut pages = pages.into_iter();
        let first = pages.next().unwrap_or_default();
        Arc::new(Self {
            rows: Mutex::new(Some(Ok(first))),
            later_pages: Mutex::new(pages.collect()),
            grants: Mutex::new(grants.into()),
            reads: Mutex::new(VecDeque::new()),
            writes: Mutex::new(Vec::new()),
            read_tokens: Mutex::new(Vec::new()),
            scans: std::sync::atomic::AtomicUsize::new(0),
            next_page_index: std::sync::atomic::AtomicUsize::new(0),
            block_scan: std::sync::atomic::AtomicBool::new(false),
            write_delay: std::time::Duration::ZERO,
            scanning: Notify::new(),
            finish_scan: Notify::new(),
        })
    }

    fn assert_done(&self) {
        assert!(
            self.grants.lock().unwrap().is_empty(),
            "missing grant calls"
        );
        assert!(
            self.reads.lock().unwrap().is_empty(),
            "missing confirming reads"
        );
    }
}

fn request(domain: &str, name: &str, bucket: i32) {
    assert_eq!((domain, name, bucket), ("uuid-d", "sem", 2));
}

#[async_trait::async_trait]
impl SemaphorePersistence for ScriptStore {
    async fn create_semaphore(
        &self,
        _: &str,
        _: &str,
        _: i32,
        _: i32,
    ) -> Result<SemaphoreMetadata, SemaphoreError> {
        panic!("unexpected metadata write")
    }
    async fn get_semaphore_metadata(
        &self,
        domain: &str,
        name: &str,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        assert_eq!((domain, name), ("uuid-d", "sem"));
        // Deliberately larger than the rows: absent rows must never become free slots.
        Ok(SemaphoreMetadata {
            size: 10,
            bucket_size: 10,
        })
    }
    async fn scan_semaphore_bucket(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        _page_size: usize,
        next_page_token: Option<&[u8]>,
    ) -> Result<SemaphoreBucketPage, AcquireError> {
        request(domain, name, bucket);
        self.scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Each manager load starts a fresh paging sequence; scans counts calls
        // across loads, including retries and replacement managers.
        let index = if next_page_token.is_none() {
            self.next_page_index
                .store(1, std::sync::atomic::Ordering::SeqCst);
            0
        } else {
            self.next_page_index
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        };
        // Go expectScan: the first page starts with no token, and each later page is
        // requested with the token the previous page returned.
        match next_page_token {
            None => assert_eq!(index, 0, "first page must start with no token"),
            Some(token) => assert_eq!(token, format!("page-{index}").as_bytes()),
        }
        if self.block_scan.load(std::sync::atomic::Ordering::SeqCst) {
            self.scanning.notify_one();
            self.finish_scan.notified().await;
        }
        let rows = if index == 0 {
            self.rows
                .lock()
                .unwrap()
                .take()
                .expect("unexpected extra scan")?
        } else {
            self.later_pages
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra scan")
        };
        // Go expectScan: every page but the last names the next one.
        let more = !self.later_pages.lock().unwrap().is_empty();
        Ok(SemaphoreBucketPage {
            rows,
            next_page_token: more.then(|| format!("page-{}", index + 1).into_bytes()),
        })
    }
    async fn get_semaphore_ownership_by_token(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        token: i32,
    ) -> Result<String, AcquireError> {
        request(domain, name, bucket);
        self.read_tokens.lock().unwrap().push(token);
        self.reads
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected confirming read")
    }
    async fn grant_semaphore_token(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        token: i32,
        owner: &str,
    ) -> Result<GrantOutcome, AcquireError> {
        request(domain, name, bucket);
        self.writes.lock().unwrap().push((token, owner.into()));
        tokio::time::sleep(self.write_delay).await;
        self.grants
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected grant/retry")
    }
}

fn token(id: i32, holder: &str) -> SemaphoreRow {
    SemaphoreRow::Token {
        token_id: id,
        holder: holder.into(),
    }
}
fn owner(id: &str, held: i32) -> SemaphoreRow {
    SemaphoreRow::Owner {
        owner_id: id.into(),
        held_token: held,
    }
}
fn free(ids: &[i32]) -> Vec<SemaphoreRow> {
    ids.iter().map(|id| token(*id, "")).collect()
}
fn new_manager(store: &Arc<ScriptStore>) -> Arc<Manager> {
    Arc::new(
        Manager::new(
            Identifier::new("uuid-d", "sem", 2).unwrap(),
            store.clone(),
            DEFAULT_IDLE_TTL_NANOS,
            Box::new(|_: &Manager| {}),
        )
        .unwrap(),
    )
}
async fn started(store: &Arc<ScriptStore>) -> Arc<Manager> {
    let manager = new_manager(store);
    manager.start().await.unwrap();
    manager
}
fn consistent(manager: &Manager) {
    let index = manager.index.lock().unwrap();
    assert_eq!(index.free_list.len(), index.free_index.len());
    for (position, token) in index.free_list.iter().enumerate() {
        assert_eq!(index.free_index.get(token), Some(&position));
    }
}
fn acquired(token_id: i32) -> AcquireResult {
    AcquireResult {
        outcome: SemaphoreAcquireOutcome::Acquired,
        token_id,
    }
}
fn no_slot() -> AcquireResult {
    AcquireResult {
        outcome: SemaphoreAcquireOutcome::NoSlot,
        token_id: 0,
    }
}
fn write_error() -> AcquireError {
    AcquireError::Internal("write timed out".into())
}

// TestStartBuildsTheFreeSetAndTheHeldIndexAcrossPages (180): aggregate
// row/index assertions; the page-token contract is tracked separately below.
#[tokio::test]
async fn matching_semaphore_start_builds_free_and_held_indexes() {
    let store = ScriptStore::new(
        vec![
            token(1, ""),
            token(2, "x"),
            token(3, ""),
            token(4, "y"),
            owner("x", 2),
            owner("y", 4),
        ],
        vec![],
    );
    let manager = started(&store).await;
    assert_eq!(manager.free_count(), 2);
    // Go: only the unheld slots are free, so the free set is exactly {1, 3}, not just its size.
    assert_eq!(manager.index.lock().unwrap().free_list, vec![1, 3]);
    assert_eq!(
        manager.index.lock().unwrap().held,
        HashMap::from([("x".into(), 2), ("y".into(), 4)])
    );
    consistent(&manager);
}

// A bucket scan derives ownership from token rows.
#[tokio::test]
async fn matching_semaphore_start_ignores_reverse_owner_rows() {
    let store = ScriptStore::new(vec![token(1, ""), token(2, ""), owner("x", 2)], vec![]);
    let manager = started(&store).await;
    let index = manager.index.lock().unwrap();
    assert_eq!(index.free_list, vec![1, 2]);
    assert!(index.held.is_empty());
}

// TestStartSkipsRowsItCannotClassify (227), representable malformed variants.
#[tokio::test]
async fn matching_semaphore_start_skips_malformed_known_rows() {
    let store = ScriptStore::new(
        vec![token(1, ""), token(0, ""), owner("x", 0), owner("", 3)],
        vec![],
    );
    let manager = started(&store).await;
    assert_eq!(manager.index.lock().unwrap().free_list, vec![1]);
    assert!(manager.index.lock().unwrap().held.is_empty());
}

// TestStartLeavesStateUntouchedWhenTheScanFails (254). The Rust persistence
// boundary returns an aggregate scan, so a partial-page error is one Err here.
#[tokio::test]
async fn matching_semaphore_scan_failure_leaves_indexes_untouched() {
    let store = ScriptStore::new(vec![], vec![]);
    *store.rows.lock().unwrap() = Some(Err(AcquireError::Internal("scan failed".into())));
    let manager = new_manager(&store);
    assert_eq!(
        manager.start().await,
        Err(ManagerError::Internal("scan failed".into()))
    );
    assert_eq!(manager.free_count(), 0);
    assert!(manager.index.lock().unwrap().held.is_empty());
    assert!(!manager.is_running());
}

// TestSecondStartIsANoOp (282).
#[tokio::test]
async fn matching_semaphore_second_start_is_noop() {
    let store = ScriptStore::new(free(&[1, 2]), vec![]);
    let manager = started(&store).await;
    manager.start().await.unwrap();
    assert_eq!(manager.free_count(), 2);
    assert_eq!(store.scans.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// TestAFailedLoadUnregistersTheManager (295); also registry
// TestSemaphoreRegistry_GetOrCreateHoldsNothingWhenTheBuildFails (129).
#[tokio::test]
async fn matching_semaphore_failed_load_unregisters_and_allows_fresh_retry() {
    let store = ScriptStore::new(vec![], vec![]);
    *store.rows.lock().unwrap() = Some(Err(AcquireError::Internal("scan failed".into())));
    let registry = Registry::new(store.clone());
    let id = Identifier::new("uuid-d", "sem", 2).unwrap();
    assert!(matches!(
        registry.get_or_create(id.clone()).await,
        Err(ManagerError::Internal(_))
    ));
    assert!(registry.by_identifier(&id).is_none());
    *store.rows.lock().unwrap() = Some(Ok(free(&[1, 2])));
    let manager = registry.get_or_create(id.clone()).await.unwrap();
    assert_eq!(manager.free_count(), 2);
    assert!(Arc::ptr_eq(
        &manager,
        &registry.get_or_create(id).await.unwrap()
    ));
    assert_eq!(store.scans.load(std::sync::atomic::Ordering::SeqCst), 2);
}

// TestAcquireBeforeTheBucketIsUsable (320), all three Go setups.
#[tokio::test]
async fn matching_semaphore_acquire_before_bucket_usable() {
    let store = ScriptStore::new(free(&[1, 2]), vec![]);
    let manager = new_manager(&store);
    manager.stop();
    assert_eq!(
        manager.acquire("a", None).await,
        Err(ManagerError::NotReady)
    );

    let store = ScriptStore::new(vec![], vec![]);
    *store.rows.lock().unwrap() = Some(Err(AcquireError::Internal("scan failed".into())));
    let manager = new_manager(&store);
    assert!(manager.start().await.is_err());
    assert_eq!(
        manager.acquire("a", None).await,
        Err(ManagerError::NotReady)
    );

    let store = ScriptStore::new(free(&[1, 2]), vec![]);
    store
        .block_scan
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let manager = new_manager(&store);
    let loading = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.start().await })
    };
    store.scanning.notified().await;
    manager.stop();
    store.finish_scan.notify_one();
    assert_eq!(loading.await.unwrap(), Err(ManagerError::NotReady));
    assert_eq!(
        manager.acquire("a", None).await,
        Err(ManagerError::NotReady)
    );
    assert_eq!(manager.free_count(), 0);
}

// TestStartDoesNotWaitOnALoadInFlight (420).
#[tokio::test]
async fn matching_semaphore_second_start_does_not_wait_for_scan() {
    let store = ScriptStore::new(free(&[1]), vec![]);
    store
        .block_scan
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let manager = new_manager(&store);
    let loading = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.start().await })
    };
    store.scanning.notified().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), manager.start())
        .await
        .unwrap()
        .unwrap();
    store.finish_scan.notify_one();
    loading.await.unwrap().unwrap();
    assert_eq!(store.scans.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// Go Start defers startup notification and manager teardown when its load is
// interrupted. Keep the scan parked until an acquire is registered as a waiter,
// then cancel the start task and verify the same bucket can be rebuilt.
#[tokio::test]
async fn matching_semaphore_aborted_start_unregisters_releases_waiter_and_rebuilds() {
    let store = ScriptStore::new(free(&[7]), vec![]);
    store
        .block_scan
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let registry = Registry::new(store.clone());
    let id = Identifier::new("uuid-d", "sem", 2).unwrap();
    let startup_registry = registry.clone();
    let startup_id = id.clone();
    let loading = tokio::spawn(async move { startup_registry.get_or_create(startup_id).await });
    store.scanning.notified().await;

    let manager = registry
        .by_identifier(&id)
        .expect("startup manager registered");
    let mut waiter = Box::pin(manager.acquire("waiter", None));
    assert!(futures_util::poll!(waiter.as_mut()).is_pending());

    loading.abort();
    assert!(matches!(loading.await, Err(error) if error.is_cancelled()));
    assert_eq!(waiter.await, Err(ManagerError::NotReady));
    assert!(registry.by_identifier(&id).is_none());

    store
        .block_scan
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let replacement = registry.get_or_create(id.clone()).await.unwrap();
    assert!(!Arc::ptr_eq(&manager, &replacement));
    assert_eq!(replacement.free_count(), 1);
    let reused = registry.get_or_create(id.clone()).await.unwrap();
    assert!(Arc::ptr_eq(&replacement, &reused));
    assert!(Arc::ptr_eq(
        &replacement,
        &registry
            .by_identifier(&id)
            .expect("replacement remains registered")
    ));
    assert_eq!(store.scans.load(std::sync::atomic::Ordering::SeqCst), 2);
}

// TestAcquireHandsBackWhatTheGrantDecided (454).
#[tokio::test]
async fn matching_semaphore_acquire_passes_through_grant_result() {
    let store = ScriptStore::new(vec![token(1, ""), token(5, "a"), owner("a", 5)], vec![]);
    store.reads.lock().unwrap().push_back(Ok("a".into()));
    let manager = started(&store).await;
    assert_eq!(manager.acquire("a", None).await.unwrap(), acquired(5));
    assert_eq!(*store.read_tokens.lock().unwrap(), vec![5]);
    store.assert_done();
    let store = ScriptStore::new(vec![token(1, "x"), owner("x", 1)], vec![]);
    let manager = started(&store).await;
    assert_eq!(manager.acquire("a", None).await.unwrap(), no_slot());
    assert!(store.writes.lock().unwrap().is_empty());
}

// TestAcquireSurfacesAFailedGrant (496).
#[tokio::test]
async fn matching_semaphore_acquire_surfaces_failed_grant() {
    let store = ScriptStore::new(free(&[1]), vec![Err(write_error())]);
    let manager = started(&store).await;
    assert_eq!(
        manager.acquire("a", None).await,
        Err(ManagerError::Internal("write timed out".into()))
    );
    assert_eq!(manager.free_count(), 1);
    assert_eq!(store.writes.lock().unwrap().len(), 1);
    store.assert_done();
}

// TestGrantOnAFreeSlot (509).
#[tokio::test]
async fn matching_semaphore_grant_on_free_slot_records_request_and_hold() {
    let store = ScriptStore::new(free(&[7]), vec![Ok(GrantOutcome::Applied)]);
    let manager = started(&store).await;
    assert_eq!(manager.grant("a", None).await.unwrap(), acquired(7));
    assert_eq!(*store.writes.lock().unwrap(), vec![(7, "a".into())]);
    assert_eq!(manager.free_count(), 0);
    assert_eq!(
        manager.index.lock().unwrap().held,
        HashMap::from([("a".into(), 7)])
    );
    store.assert_done();
}

// TestGrantRetriesADifferentSlotWhenTheWriteSaysTaken (537).
#[tokio::test]
async fn matching_semaphore_grant_retries_different_slot_when_taken() {
    let store = ScriptStore::new(
        free(&[1, 2, 3]),
        vec![Ok(GrantOutcome::SlotTaken), Ok(GrantOutcome::Applied)],
    );
    let manager = started(&store).await;
    let result = manager.grant("a", None).await.unwrap();
    let writes = store.writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    assert_ne!(writes[0].0, writes[1].0);
    assert_eq!(result, acquired(writes[1].0));
    assert_eq!(manager.free_count(), 1);
    assert!(!manager
        .index
        .lock()
        .unwrap()
        .free_index
        .contains_key(&writes[0].0));
    consistent(&manager);
    store.assert_done();
}

// TestGrantGivesUpAfterMaxAttempts (562).
#[tokio::test]
async fn matching_semaphore_grant_gives_up_after_max_attempts() {
    assert_eq!(MAX_GRANT_ATTEMPTS, 3, "Go maxGrantAttempts");
    let store = ScriptStore::new(
        free(&(1..=10).collect::<Vec<_>>()),
        (0..3).map(|_| Ok(GrantOutcome::SlotTaken)).collect(),
    );
    let manager = started(&store).await;
    assert_eq!(manager.grant("a", None).await.unwrap(), no_slot());
    let writes = store.writes.lock().unwrap();
    assert_eq!(writes.len(), 3);
    assert_eq!(writes.iter().map(|w| w.0).collect::<HashSet<_>>().len(), 3);
    assert_eq!(manager.free_count(), 7);
    store.assert_done();
}

// TestGrantWhenTheWriteSaysTheOwnerAlreadyHolds (600), both Go subcases.
#[tokio::test]
async fn matching_semaphore_write_already_held_returns_reserved_slot() {
    for (held, count) in [(9, 3), (2, 2)] {
        let store = ScriptStore::new(free(&[1, 2, 3]), vec![Ok(GrantOutcome::AlreadyHeld(held))]);
        let manager = started(&store).await;
        assert_eq!(manager.grant("a", None).await.unwrap(), acquired(held));
        assert_eq!(manager.free_count(), count);
        assert_eq!(
            manager.index.lock().unwrap().held,
            HashMap::from([("a".into(), held)])
        );
        assert_eq!(store.writes.lock().unwrap().len(), 1);
        consistent(&manager);
        store.assert_done();
    }
}

// TestGrantRejectsAnAlreadyHeldWriteWithNoToken (651).
#[tokio::test]
async fn matching_semaphore_already_held_without_token_is_internal_error() {
    let store = ScriptStore::new(
        free(&[1, 2, 3]),
        vec![Ok(GrantOutcome::AlreadyHeld(0)), Ok(GrantOutcome::Applied)],
    );
    let manager = started(&store).await;
    assert!(
        matches!(manager.grant("a", None).await, Err(ManagerError::Internal(message)) if message.contains("already-held slot without a token"))
    );
    assert_eq!(manager.free_count(), 3);
    assert!(manager.index.lock().unwrap().held.is_empty());
    consistent(&manager);
    assert_eq!(
        manager.grant("a", None).await.unwrap().outcome,
        SemaphoreAcquireOutcome::Acquired
    );
    assert_eq!(store.writes.lock().unwrap().len(), 2);
    store.assert_done();
}

// TestGrantReturnsTheSlotWhenTheWriteFails (679).
#[tokio::test]
async fn matching_semaphore_failed_writes_do_not_drain_free_set() {
    let store = ScriptStore::new(
        free(&[1, 2, 3, 4, 5]),
        (0..3).map(|_| Err(write_error())).collect(),
    );
    let manager = started(&store).await;
    for i in 0..3 {
        assert_eq!(
            manager.grant(&format!("owner-{i}"), None).await,
            Err(ManagerError::Internal("write timed out".into()))
        );
        assert_eq!(manager.free_count(), 5);
        assert_eq!(store.writes.lock().unwrap().len(), i + 1);
        assert!(manager.index.lock().unwrap().held.is_empty());
        consistent(&manager);
    }
    store.assert_done();
}

// TestGrantWhenTheReverseIndexIsStale (716), all three Go subcases.
#[tokio::test]
async fn matching_semaphore_stale_reverse_index_free_taken_and_missing() {
    let missing =
        AcquireError::NotFound(cadence_api::errors::EntityNotExistsError::new("not found"));
    for (read, count, token_held_by_b) in [
        (Ok(String::new()), 3, None),
        (Ok("b".into()), 2, Some(5)),
        (Err(missing), 2, None),
    ] {
        let mut rows = free(&[1, 2, 3]);
        rows.push(token(5, "a"));
        let store = ScriptStore::new(rows, vec![Ok(GrantOutcome::Applied)]);
        store.reads.lock().unwrap().push_back(read);
        let manager = started(&store).await;
        let result = manager.grant("a", None).await.unwrap();
        assert_eq!(result.outcome, SemaphoreAcquireOutcome::Acquired);
        assert_eq!(manager.free_count(), count);
        assert_eq!(*store.read_tokens.lock().unwrap(), vec![5]);
        assert_eq!(
            manager.index.lock().unwrap().held.get("a"),
            Some(&result.token_id)
        );
        assert_eq!(
            manager.index.lock().unwrap().held.get("b").copied(),
            token_held_by_b
        );
        consistent(&manager);
        store.assert_done();
    }
}

// TestGrantSurfacesAConfirmingReadFailure (772).
#[tokio::test]
async fn matching_semaphore_confirming_read_failure_is_preserved() {
    let store = ScriptStore::new(vec![token(1, ""), token(5, "a")], vec![]);
    store
        .reads
        .lock()
        .unwrap()
        .push_back(Err(AcquireError::Internal("cassandra unavailable".into())));
    let manager = started(&store).await;
    assert_eq!(
        manager.grant("a", None).await,
        Err(ManagerError::Internal("cassandra unavailable".into()))
    );
    assert_eq!(manager.free_count(), 1);
    assert_eq!(manager.index.lock().unwrap().held.get("a"), Some(&5));
    assert!(store.writes.lock().unwrap().is_empty());
    store.assert_done();
}

// TestDropStaleHold (786), both Go subcases.
#[tokio::test]
async fn matching_semaphore_refresh_stale_hold_only_returns_proven_free_slot() {
    for (holder, count) in [(None, 2), (Some(""), 3)] {
        let store = ScriptStore::new(
            vec![token(1, ""), token(2, ""), token(5, "a"), owner("a", 5)],
            vec![],
        );
        let manager = started(&store).await;
        manager.refresh_stale_hold("a", 5, holder);
        assert!(manager.index.lock().unwrap().held.is_empty());
        assert_eq!(manager.free_count(), count);
        consistent(&manager);
    }
}

// TestFreeSetSurvivesConcurrentReserveAndUnreserve (854).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matching_semaphore_free_set_survives_concurrent_reserve_unreserve() {
    let store = ScriptStore::new(free(&(1..=8).collect::<Vec<_>>()), vec![]);
    let manager = started(&store).await;
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let manager = &manager;
            scope.spawn(move || {
                for _ in 0..50 {
                    if let Some(id) = manager.reserve() {
                        manager.unreserve(id);
                    }
                }
            });
        }
    });
    assert_eq!(manager.free_count(), 8);
    consistent(&manager);
}

// TestConcurrentGrantsHandOutDistinctSlots (880).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matching_semaphore_concurrent_grants_are_distinct() {
    let store = ScriptStore::new(
        free(&(1..=20).collect::<Vec<_>>()),
        (0..20).map(|_| Ok(GrantOutcome::Applied)).collect(),
    );
    let manager = started(&store).await;
    let mut tasks = Vec::new();
    for i in 0..20 {
        let manager = manager.clone();
        tasks.push(tokio::spawn(async move {
            manager.grant(&format!("owner-{i}"), None).await.unwrap()
        }));
    }
    let mut seen = HashSet::new();
    for task in tasks {
        let result = task.await.unwrap();
        assert_eq!(result.outcome, SemaphoreAcquireOutcome::Acquired);
        assert!(seen.insert(result.token_id), "duplicate slot");
    }
    assert_eq!(manager.free_count(), 0);
    consistent(&manager);
    store.assert_done();
}

// TestLifecycleUnderConcurrentGrants (919). State/grant results depend on
// scheduling, as in Go; only consistency and completion are asserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matching_semaphore_lifecycle_under_concurrent_grants() {
    for _ in 0..10 {
        let store = ScriptStore::new(
            free(&(1..=8).collect::<Vec<_>>()),
            (0..8).map(|_| Ok(GrantOutcome::Applied)).collect(),
        );
        let manager = new_manager(&store);
        let barrier = Arc::new(tokio::sync::Barrier::new(10));
        let mut tasks = Vec::new();
        for action in 0..10 {
            let manager = manager.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                match action {
                    0 => {
                        let _ = manager.start().await;
                    }
                    1 => manager.stop(),
                    _ => {
                        let _ = manager.grant(&format!("owner-{action}"), None).await;
                    }
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        consistent(&manager);
    }
}

// TestAcquireKeepsAManagerLoaded (999), using Rust's explicit idle sweep.
#[tokio::test]
async fn matching_semaphore_acquire_refreshes_idle_time() {
    let store = ScriptStore::new(vec![token(1, "x"), owner("x", 1)], vec![]);
    let ttl = 10_000_000_000;
    let registry = Registry::new(store).with_idle_ttl(ttl);
    let id = Identifier::new("uuid-d", "sem", 2).unwrap();
    let manager = registry.get_or_create(id.clone()).await.unwrap();
    let before = now_nanos();
    // Pin the old mark at half the TTL ago without wall-clock sleeping.
    manager.liveness.mark_alive(before - ttl / 2);
    assert_eq!(manager.acquire("a", None).await.unwrap(), no_slot());
    registry.sweep_idle(before + ttl / 2);
    assert!(registry.by_identifier(&id).is_some());
    registry.sweep_idle(now_nanos() + 2 * ttl);
    assert!(registry.by_identifier(&id).is_none());
    assert!(!manager.is_running());
}

// Go TestNewManagerValidatesItsParams (semaphore_manager_test.go:136): each case
// drops one required value, and the constructor returns BadRequest with no manager.
// Go's nil Tokens, Logger, OnStopFn and TimeSource cases have no Rust case: the store
// and stop callback are required by type, and Rust has no logger or injected clock.
#[test]
fn matching_semaphore_new_manager_validates_params() {
    let store = ScriptStore::new(vec![], vec![]);
    let valid = || Identifier::new("uuid-d", "sem", 2).unwrap();
    let cases = [
        (
            "no identifier domain",
            Identifier {
                domain_id: String::new(),
                semaphore_name: "sem".into(),
                bucket: 2,
            },
            DEFAULT_IDLE_TTL_NANOS,
        ),
        (
            "no identifier name",
            Identifier {
                domain_id: "uuid-d".into(),
                semaphore_name: String::new(),
                bucket: 2,
            },
            DEFAULT_IDLE_TTL_NANOS,
        ),
        (
            "negative identifier bucket",
            Identifier {
                domain_id: "uuid-d".into(),
                semaphore_name: "sem".into(),
                bucket: -1,
            },
            DEFAULT_IDLE_TTL_NANOS,
        ),
        ("no idle ttl", valid(), 0),
        ("negative idle ttl", valid(), -1_000_000_000),
    ];
    for (name, id, idle_ttl) in cases {
        let result = Manager::new(id, store.clone(), idle_ttl, Box::new(|_: &Manager| {}));
        assert!(
            matches!(result, Err(ManagerError::BadRequest(_))),
            "{name}: a misconfigured manager is never worth retrying"
        );
    }
}

// Go TestStartBuildsTheFreeSetAndTheHeldIndexAcrossPages (semaphore_manager_test.go:180):
// the scan arrives in three pages, and Start follows each token to the end.
#[tokio::test]
async fn matching_semaphore_scan_threads_page_tokens() {
    let store = ScriptStore::with_pages(
        vec![
            vec![token(1, ""), token(2, "owner-x")],
            vec![token(3, ""), token(4, "owner-y")],
            vec![owner("owner-x", 2), owner("owner-y", 4)],
        ],
        vec![],
    );
    let manager = started(&store).await;
    assert_eq!(store.scans.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(manager.free_count(), 2, "only the unheld slots are free");
    let index = manager.index.lock().unwrap();
    assert_eq!(index.free_list, vec![1, 3]);
    assert_eq!(
        index.held,
        std::collections::HashMap::from([("owner-x".to_string(), 2), ("owner-y".to_string(), 4)])
    );
}

// TestStartSkipsRowsItCannotClassify (227). Go's nil, zero-value, and type-7 rows
// all reach the Rust load as `SemaphoreRow::Unknown`; the load must step over each.
#[tokio::test]
async fn matching_semaphore_scan_skips_nil_and_unknown_rows() {
    let store = ScriptStore::new(
        vec![
            token(1, ""),
            SemaphoreRow::Unknown,
            SemaphoreRow::Unknown,
            SemaphoreRow::Unknown,
            token(0, ""),
            owner("owner-x", 0),
            owner("", 3),
        ],
        vec![],
    );
    let manager = started(&store).await;
    assert_eq!(manager.index.lock().unwrap().free_list, vec![1]);
    assert!(manager.index.lock().unwrap().held.is_empty());
}

#[tokio::test]
async fn matching_semaphore_acquire_honors_deadline_while_starting() {
    let store = ScriptStore::new(free(&[1]), vec![]);
    store
        .block_scan
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let manager = new_manager(&store);
    let loading = {
        let manager = manager.clone();
        tokio::spawn(async move { manager.start().await })
    };
    store.scanning.notified().await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(20);
    // The scan is still blocked, so only the caller's deadline can end this acquire.
    let result = manager.acquire("a", Some(deadline)).await;
    store.finish_scan.notify_one();
    loading.await.unwrap().unwrap();
    assert_eq!(result, Err(ManagerError::Deadline));
    assert!(store.writes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn matching_semaphore_grant_stops_retrying_at_deadline() {
    let mut store = ScriptStore::new(
        free(&[1, 2, 3, 4, 5]),
        (0..3).map(|_| Ok(GrantOutcome::SlotTaken)).collect(),
    );
    // The first write outlasts the deadline and reports the slot taken, so the
    // second pass through the loop must stop instead of writing again.
    Arc::get_mut(&mut store).unwrap().write_delay = std::time::Duration::from_millis(40);
    let manager = started(&store).await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(10);
    let result = manager.grant("a", Some(deadline)).await;
    assert_eq!(result, Err(ManagerError::Deadline));
    assert_eq!(store.writes.lock().unwrap().len(), 1);
    assert_eq!(manager.free_count(), 4);
}

// TestGrantRejectsAnUnrecognizedWriteOutcome (699).
#[tokio::test]
async fn matching_semaphore_grant_rejects_unknown_write_outcome() {
    let store = ScriptStore::new(free(&[1]), vec![Ok(GrantOutcome::Unknown)]);
    let manager = started(&store).await;
    let result = manager.grant("a", None).await;
    assert!(
        matches!(&result, Err(ManagerError::Internal(message)) if message.contains("unexpected grant outcome")),
        "a caller must be able to tell this apart from contention, got {result:?}"
    );
    assert_eq!(manager.free_count(), 1);
    store.assert_done();
}

// TestALateStopUnregistersOnlyItself (1028), the replacement-stays-registered
// assertion. The self-unregister half is the test below.
#[tokio::test]
async fn matching_semaphore_late_stop_leaves_replacement_registered() {
    let store = ScriptStore::new(free(&[1]), vec![]);
    let registry = Registry::new(store.clone());
    let id = Identifier::new("uuid-d", "sem", 2).unwrap();
    let old = registry.get_or_create(id.clone()).await.unwrap();
    assert!(registry.unregister(&old));
    *store.rows.lock().unwrap() = Some(Ok(free(&[1])));
    let replacement = registry.get_or_create(id.clone()).await.unwrap();
    old.stop();
    assert!(Arc::ptr_eq(
        &replacement,
        &registry.by_identifier(&id).unwrap()
    ));
    replacement.stop();
}

// TestALateStopUnregistersOnlyItself (1028), the self-unregister half (Go OnStopFn).
#[tokio::test]
async fn matching_semaphore_late_stop_unregisters_only_itself() {
    let store = ScriptStore::new(free(&[1]), vec![]);
    let registry = Registry::new(store.clone());
    let id = Identifier::new("uuid-d", "sem", 2).unwrap();
    let old = registry.get_or_create(id.clone()).await.unwrap();
    assert!(registry.unregister(&old));
    *store.rows.lock().unwrap() = Some(Ok(free(&[1])));
    let replacement = registry.get_or_create(id.clone()).await.unwrap();
    old.stop();
    assert!(Arc::ptr_eq(
        &replacement,
        &registry.by_identifier(&id).unwrap()
    ));
    replacement.stop();
    assert!(
        registry.by_identifier(&id).is_none(),
        "Go Stop invokes onStopFn"
    );
}
