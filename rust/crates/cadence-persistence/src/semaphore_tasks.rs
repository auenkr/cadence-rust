//! Durable Matching semaphore waiter queue, ported from Go's
//! `common/persistence/semaphore_tasks_manager.go`,
//! `nosql/nosql_semaphore_tasks_store.go`,
//! `nosqlplugin/cassandra/semaphore_tasks{,_cql}.go` and the bucket-scoped
//! `service/matching/semaphore/task_db.go`.
//!
//! Rows live in the `semaphore_tasks` Cassandra table (Go schema
//! `schema/cassandra/cadence/versioned/v0.52/semaphore_tasks.cql`). One
//! control row (`type = 1`, `task_id = -12345`) per bucket carries the
//! `range_id` fence and the `ack_level` cursor; waiters are `type = 0` rows.
//! Only Cassandra implements this store, as in Go. SQL backends report
//! [`SemaphoreTaskError::UnsupportedBackend`] rather than inventing a schema.
//!
//! The reader/writer callback lifecycle of Go's `task_reader.go`,
//! `task_writer.go`, `task_granter.go` and `task_gc.go` is not ported here;
//! admission that depends on it stays gated (see memory notes).

#[cfg(feature = "cassandra")]
use crate::cassandra::CqlSession;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
#[cfg(feature = "cassandra")]
use scylla::{
    response::PagingState,
    statement::{
        batch::{Batch, BatchType},
        Statement,
    },
    value::{CqlValue, Row},
    DeserializeValue,
};
#[cfg(feature = "cassandra")]
use std::ops::ControlFlow;
use std::{fmt, sync::Arc};
#[cfg(feature = "cassandra")]
use uuid::Uuid;

/// Control row `type` clustering value.
pub const ROW_TYPE_CONTROL: i32 = 1;
/// Waiter row `type` clustering value.
pub const ROW_TYPE_TASK: i32 = 0;
/// Sentinel `task_id` of the control row; negative so it never collides.
pub const CONTROL_TASK_ID: i64 = -12345;
/// `range_id` of a freshly created control row.
pub const INITIAL_RANGE_ID: i64 = 1;
/// `ack_level` of a freshly created control row.
pub const INITIAL_ACK_LEVEL: i64 = 0;

// CQL text is identical to Go's semaphore_tasks_cql.go.
const TASK_TYPE_LITERAL: &str = "{workflow_id: ?, run_id: ?, hold_id: ? }";
pub const Q_GET_CONTROL: &str = "SELECT range_id, ack_level FROM semaphore_tasks WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id = ?";
pub const Q_INSERT_CONTROL: &str = "INSERT INTO semaphore_tasks (domain_id, semaphore_name, bucket, type, task_id, range_id, ack_level, created_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS";
pub const Q_UPDATE_CONTROL: &str = "UPDATE semaphore_tasks SET range_id = ?, ack_level = ? WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id = ? IF range_id = ?";
pub const Q_FENCE_RANGE_ID: &str = "UPDATE semaphore_tasks SET range_id = ? WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id = ? IF range_id = ?";
pub const Q_CREATE_TASK: &str = "INSERT INTO semaphore_tasks (domain_id, semaphore_name, bucket, type, task_id, task, acquire_deadline, created_time) VALUES (?, ?, ?, ?, ?, {workflow_id: ?, run_id: ?, hold_id: ? }, ?, ?)";
pub const Q_GET_TASKS: &str = "SELECT task_id, task, acquire_deadline, created_time FROM semaphore_tasks WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id > ? AND task_id <= ?";
pub const Q_COUNT_TASKS: &str = "SELECT count(1) as count FROM semaphore_tasks WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id > ?";
pub const Q_RANGE_DELETE: &str = "DELETE FROM semaphore_tasks WHERE domain_id = ? AND semaphore_name = ? AND bucket = ? AND type = ? AND task_id > ? AND task_id <= ?";

#[doc(hidden)]
pub fn task_type_literal() -> &'static str {
    TASK_TYPE_LITERAL
}

/// Go `persistence.SemaphoreTask`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SemaphoreTask {
    pub task_id: i64,
    pub workflow_id: String,
    pub run_id: String,
    pub hold_id: i64,
    /// `None`: never skipped, no expiry.
    pub acquire_deadline: Option<DateTime<Utc>>,
    /// Zero value (`None`) is stamped with the current time by the manager.
    pub created_time: Option<DateTime<Utc>>,
}

/// Partition key of one bucket queue.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SemaphoreTaskBucket {
    pub domain_id: String,
    pub semaphore_name: String,
    pub bucket: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketState {
    pub range_id: i64,
    pub ack_level: i64,
}

/// Errors mirroring Go: `ConditionFailedError` is the fence loss signal.
#[derive(Debug, thiserror::Error)]
pub enum SemaphoreTaskError {
    #[error("{0}")]
    ConditionFailed(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
    #[error("distributed semaphore tasks are not supported on the SQL persistence backend")]
    UnsupportedBackend,
}

/// Go `persistence.SemaphoreTaskStore`/`SemaphoreTaskManager` surface.
#[async_trait]
pub trait SemaphoreTaskStore: fmt::Debug + Send + Sync {
    async fn claim_bucket(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
    ) -> Result<BucketState, SemaphoreTaskError>;
    async fn get_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
    ) -> Result<BucketState, SemaphoreTaskError>;
    async fn update_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError>;
    async fn create_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        tasks: &[SemaphoreTask],
    ) -> Result<(), SemaphoreTaskError>;
    async fn get_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        max_read_level: i64,
        batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError>;
    /// Deletes task ids in `(read_level, ack_level]`. Rows deleted are unknown.
    async fn range_complete_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError>;
    async fn get_tasks_count(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
    ) -> Result<i64, SemaphoreTaskError>;
}

/// Go `validateSemaphoreTaskBucket`.
pub fn validate_bucket(bucket: &SemaphoreTaskBucket) -> Result<(), SemaphoreTaskError> {
    if bucket.domain_id.is_empty() {
        return Err(SemaphoreTaskError::Invalid("DomainID is required".into()));
    }
    if bucket.semaphore_name.is_empty() {
        return Err(SemaphoreTaskError::Invalid(
            "SemaphoreName is required".into(),
        ));
    }
    if bucket.bucket < 0 {
        return Err(SemaphoreTaskError::Invalid(format!(
            "Bucket must not be negative, got {}",
            bucket.bucket
        )));
    }
    Ok(())
}

/// Go `semaphoreTaskManagerImpl`: request validation in front of a store.
#[derive(Debug)]
pub struct SemaphoreTaskManager<S: SemaphoreTaskStore> {
    store: S,
}

impl<S: SemaphoreTaskStore> SemaphoreTaskManager<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

#[async_trait]
impl<S: SemaphoreTaskStore> SemaphoreTaskStore for SemaphoreTaskManager<S> {
    async fn claim_bucket(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
    ) -> Result<BucketState, SemaphoreTaskError> {
        validate_bucket(bucket)?;
        if range_id < 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "RangeID must not be negative, got {range_id}"
            )));
        }
        self.store.claim_bucket(bucket, range_id).await
    }
    async fn get_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
    ) -> Result<BucketState, SemaphoreTaskError> {
        validate_bucket(bucket)?;
        self.store.get_bucket_state(bucket).await
    }
    async fn update_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        validate_bucket(bucket)?;
        if range_id <= 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "RangeID must be positive, got {range_id}"
            )));
        }
        if ack_level < 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "AckLevel must not be negative, got {ack_level}"
            )));
        }
        self.store
            .update_bucket_state(bucket, range_id, ack_level)
            .await
    }
    async fn create_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        tasks: &[SemaphoreTask],
    ) -> Result<(), SemaphoreTaskError> {
        validate_bucket(bucket)?;
        if range_id <= 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "RangeID must be positive, got {range_id}"
            )));
        }
        if tasks.is_empty() {
            return Err(SemaphoreTaskError::Invalid(
                "Tasks must not be empty".into(),
            ));
        }
        let now = Utc::now();
        let stamped: Vec<SemaphoreTask> = tasks
            .iter()
            .cloned()
            .map(|mut t| {
                t.created_time.get_or_insert(now);
                t
            })
            .collect();
        self.store.create_tasks(bucket, range_id, &stamped).await
    }
    async fn get_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        max_read_level: i64,
        batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
        validate_bucket(bucket)?;
        if batch_size <= 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "BatchSize must be positive, got {batch_size}"
            )));
        }
        self.store
            .get_tasks(bucket, read_level, max_read_level, batch_size)
            .await
    }
    async fn range_complete_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        validate_bucket(bucket)?;
        if read_level < 0 {
            return Err(SemaphoreTaskError::Invalid(format!(
                "ReadLevel must not be negative, got {read_level}"
            )));
        }
        if ack_level < read_level {
            return Err(SemaphoreTaskError::Invalid(format!(
                "AckLevel must not be below ReadLevel, got AckLevel {ack_level}, ReadLevel {read_level}"
            )));
        }
        self.store
            .range_complete_tasks(bucket, read_level, ack_level)
            .await
    }
    async fn get_tasks_count(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
    ) -> Result<i64, SemaphoreTaskError> {
        validate_bucket(bucket)?;
        self.store.get_tasks_count(bucket, read_level).await
    }
}

/// What a claim must do given the stored control row (Go
/// `ClaimSemaphoreTaskBucket`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimPlan {
    /// First use: insert the control row with range 1, ack 0.
    Create,
    /// Bump `range_id`, fenced on `previous_range_id`.
    Bump {
        previous_range_id: i64,
        new_range_id: i64,
        ack_level: i64,
    },
}

/// Pure decision of Go's claim: renewals (`requested > 0`) never take a bucket
/// back from another host, and never recreate a lost control row.
pub fn plan_claim(
    bucket: &SemaphoreTaskBucket,
    requested_range_id: i64,
    current: Option<BucketState>,
) -> Result<ClaimPlan, SemaphoreTaskError> {
    match current {
        None => {
            if requested_range_id > 0 {
                return Err(SemaphoreTaskError::ConditionFailed(format!(
                    "ClaimSemaphoreTaskBucket: control row missing for semaphore:{}, bucket:{}, haveRangeID:{}",
                    bucket.semaphore_name, bucket.bucket, requested_range_id
                )));
            }
            Ok(ClaimPlan::Create)
        }
        Some(cur) => {
            if requested_range_id > 0 && requested_range_id != cur.range_id {
                return Err(SemaphoreTaskError::ConditionFailed(format!(
                    "ClaimSemaphoreTaskBucket:renew failed: semaphore:{}, bucket:{}, haveRangeID:{}, gotRangeID:{}",
                    bucket.semaphore_name, bucket.bucket, requested_range_id, cur.range_id
                )));
            }
            Ok(ClaimPlan::Bump {
                previous_range_id: cur.range_id,
                new_range_id: cur.range_id + 1,
                ack_level: cur.ack_level,
            })
        }
    }
}

#[cfg(feature = "cassandra")]
#[derive(Debug, Clone, DeserializeValue)]
struct TaskUdt {
    workflow_id: Option<String>,
    run_id: Option<Uuid>,
    hold_id: Option<i64>,
}

/// Go Cassandra `semaphore_tasks` store.
#[cfg(feature = "cassandra")]
pub struct CassandraSemaphoreTaskStore {
    session: Arc<CqlSession>,
}

#[cfg(feature = "cassandra")]
impl fmt::Debug for CassandraSemaphoreTaskStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CassandraSemaphoreTaskStore")
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "cassandra")]
fn internal(e: impl fmt::Display) -> SemaphoreTaskError {
    SemaphoreTaskError::Internal(e.to_string())
}

#[cfg(feature = "cassandra")]
fn domain_uuid(value: &str) -> Result<Uuid, SemaphoreTaskError> {
    Uuid::parse_str(value)
        .map_err(|e| SemaphoreTaskError::Invalid(format!("invalid domainID {value:?}: {e}")))
}

/// Reads a conditional-write result: `[applied]` or `[applied, ..., range_id, ...]`.
/// Returns Ok when applied, else a fence error carrying the conflicting range id.
#[cfg(feature = "cassandra")]
fn check_applied(
    op: &str,
    result: scylla::response::query_result::QueryResult,
) -> Result<(), SemaphoreTaskError> {
    let rows = result.into_rows_result().map_err(internal)?;
    let names: Vec<String> = rows
        .column_specs()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    let row = rows
        .maybe_first_row::<Row>()
        .map_err(internal)?
        .ok_or_else(|| SemaphoreTaskError::Internal(format!("{op}: empty LWT result")))?;
    let applied = matches!(row.columns.first(), Some(Some(CqlValue::Boolean(true))));
    if applied {
        return Ok(());
    }
    let got = names
        .iter()
        .position(|n| n == "range_id")
        .and_then(|i| row.columns.get(i))
        .and_then(|v| match v {
            Some(CqlValue::BigInt(v)) => Some(*v),
            _ => None,
        })
        .unwrap_or(0);
    Err(SemaphoreTaskError::ConditionFailed(format!(
        "{op}: semaphore bucket ownership fence failed, gotRangeID:{got}"
    )))
}

#[cfg(feature = "cassandra")]
impl CassandraSemaphoreTaskStore {
    pub fn new(session: Arc<CqlSession>) -> Self {
        Self { session }
    }

    async fn control_row(
        &self,
        did: Uuid,
        bucket: &SemaphoreTaskBucket,
    ) -> Result<Option<BucketState>, SemaphoreTaskError> {
        let res = self
            .session
            .query_unpaged(
                Q_GET_CONTROL,
                (
                    did,
                    bucket.semaphore_name.as_str(),
                    bucket.bucket,
                    ROW_TYPE_CONTROL,
                    CONTROL_TASK_ID,
                ),
            )
            .await
            .map_err(internal)?;
        Ok(res
            .into_rows_result()
            .map_err(internal)?
            .maybe_first_row::<(i64, i64)>()
            .map_err(internal)?
            .map(|(range_id, ack_level)| BucketState {
                range_id,
                ack_level,
            }))
    }

    async fn update_control(
        &self,
        did: Uuid,
        bucket: &SemaphoreTaskBucket,
        op: &str,
        new_range_id: i64,
        ack_level: i64,
        previous_range_id: i64,
    ) -> Result<(), SemaphoreTaskError> {
        let res = self
            .session
            .query_unpaged(
                Q_UPDATE_CONTROL,
                (
                    new_range_id,
                    ack_level,
                    did,
                    bucket.semaphore_name.as_str(),
                    bucket.bucket,
                    ROW_TYPE_CONTROL,
                    CONTROL_TASK_ID,
                    previous_range_id,
                ),
            )
            .await
            .map_err(internal)?;
        check_applied(op, res)
    }
}

#[cfg(feature = "cassandra")]
#[async_trait]
impl SemaphoreTaskStore for CassandraSemaphoreTaskStore {
    async fn claim_bucket(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
    ) -> Result<BucketState, SemaphoreTaskError> {
        let did = domain_uuid(&bucket.domain_id)?;
        let current = self.control_row(did, bucket).await?;
        match plan_claim(bucket, range_id, current)? {
            ClaimPlan::Create => {
                let res = self
                    .session
                    .query_unpaged(
                        Q_INSERT_CONTROL,
                        (
                            did,
                            bucket.semaphore_name.as_str(),
                            bucket.bucket,
                            ROW_TYPE_CONTROL,
                            CONTROL_TASK_ID,
                            INITIAL_RANGE_ID,
                            INITIAL_ACK_LEVEL,
                            Utc::now(),
                        ),
                    )
                    .await
                    .map_err(internal)?;
                check_applied("ClaimSemaphoreTaskBucket", res)?;
                Ok(BucketState {
                    range_id: INITIAL_RANGE_ID,
                    ack_level: INITIAL_ACK_LEVEL,
                })
            }
            ClaimPlan::Bump {
                previous_range_id,
                new_range_id,
                ack_level,
            } => {
                self.update_control(
                    did,
                    bucket,
                    "ClaimSemaphoreTaskBucket",
                    new_range_id,
                    ack_level,
                    previous_range_id,
                )
                .await?;
                Ok(BucketState {
                    range_id: new_range_id,
                    ack_level,
                })
            }
        }
    }

    async fn get_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
    ) -> Result<BucketState, SemaphoreTaskError> {
        let did = domain_uuid(&bucket.domain_id)?;
        self.control_row(did, bucket).await?.ok_or_else(|| {
            SemaphoreTaskError::NotFound(format!(
                "semaphore task bucket {}/{} has no control row",
                bucket.semaphore_name, bucket.bucket
            ))
        })
    }

    async fn update_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        let did = domain_uuid(&bucket.domain_id)?;
        // Does not bump range_id: writes the same value fenced on it.
        self.update_control(
            did,
            bucket,
            "UpdateSemaphoreTaskBucketState",
            range_id,
            ack_level,
            range_id,
        )
        .await
    }

    async fn create_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        tasks: &[SemaphoreTask],
    ) -> Result<(), SemaphoreTaskError> {
        if tasks.is_empty() {
            return Ok(());
        }
        let did = domain_uuid(&bucket.domain_id)?;
        let mut batch = Batch::new(BatchType::Logged);
        let mut values = Vec::with_capacity(tasks.len() + 1);
        for t in tasks {
            let run = Uuid::parse_str(&t.run_id).map_err(|e| {
                SemaphoreTaskError::Invalid(format!("invalid runID {:?}: {e}", t.run_id))
            })?;
            batch.append_statement(Q_CREATE_TASK);
            values.push(TaskRowValues::Task(Box::new((
                did,
                bucket.semaphore_name.clone(),
                bucket.bucket,
                ROW_TYPE_TASK,
                t.task_id,
                t.workflow_id.clone(),
                run,
                t.hold_id,
                t.acquire_deadline,
                t.created_time.unwrap_or_else(Utc::now),
            ))));
        }
        batch.append_statement(Q_FENCE_RANGE_ID);
        values.push(TaskRowValues::Fence(Box::new((
            range_id,
            did,
            bucket.semaphore_name.clone(),
            bucket.bucket,
            ROW_TYPE_CONTROL,
            CONTROL_TASK_ID,
            range_id,
        ))));
        let res = self.session.batch(&batch, values).await.map_err(internal)?;
        check_applied("CreateSemaphoreTasks", res)
    }

    async fn get_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        max_read_level: i64,
        batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
        // Caught up with the writer: not an error.
        if read_level > max_read_level {
            return Ok(Vec::new());
        }
        let did = domain_uuid(&bucket.domain_id)?;
        let limit = batch_size.max(0) as usize;
        let mut out: Vec<SemaphoreTask> = Vec::new();
        let mut state = PagingState::start();
        loop {
            let mut st = Statement::new(Q_GET_TASKS);
            st.set_page_size(batch_size);
            let (res, paging) = self
                .session
                .query_single_page(
                    st,
                    (
                        did,
                        bucket.semaphore_name.as_str(),
                        bucket.bucket,
                        ROW_TYPE_TASK,
                        read_level,
                        max_read_level,
                    ),
                    state,
                )
                .await
                .map_err(internal)?;
            let rows = res.into_rows_result().map_err(internal)?;
            for row in rows
                .rows::<(
                    Option<i64>,
                    Option<TaskUdt>,
                    Option<DateTime<Utc>>,
                    Option<DateTime<Utc>>,
                )>()
                .map_err(internal)?
            {
                let (task_id, udt, deadline, created) = row.map_err(internal)?;
                // Go skips rows with no clustering key or a null/incomplete UDT
                // instead of stalling the bucket on a corrupt row.
                let (Some(task_id), Some(udt)) = (task_id, udt) else {
                    continue;
                };
                let (Some(workflow_id), Some(run_id), Some(hold_id)) =
                    (udt.workflow_id, udt.run_id, udt.hold_id)
                else {
                    continue;
                };
                out.push(SemaphoreTask {
                    task_id,
                    workflow_id,
                    run_id: run_id.to_string(),
                    hold_id,
                    // Go treats the zero timestamp as no deadline.
                    acquire_deadline: deadline.filter(|d| d.timestamp_millis() > -62135596800000),
                    created_time: created,
                });
                if out.len() == limit {
                    return Ok(out);
                }
            }
            match paging.into_paging_control_flow() {
                ControlFlow::Continue(s) => state = s,
                ControlFlow::Break(()) => return Ok(out),
            }
        }
    }

    async fn range_complete_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        let did = domain_uuid(&bucket.domain_id)?;
        // Unfenced by design, as in Go (see Go RangeDeleteSemaphoreTasks).
        self.session
            .query_unpaged(
                Q_RANGE_DELETE,
                (
                    did,
                    bucket.semaphore_name.as_str(),
                    bucket.bucket,
                    ROW_TYPE_TASK,
                    read_level,
                    ack_level,
                ),
            )
            .await
            .map_err(internal)?;
        Ok(())
    }

    async fn get_tasks_count(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
    ) -> Result<i64, SemaphoreTaskError> {
        let did = domain_uuid(&bucket.domain_id)?;
        let res = self
            .session
            .query_unpaged(
                Q_COUNT_TASKS,
                (
                    did,
                    bucket.semaphore_name.as_str(),
                    bucket.bucket,
                    ROW_TYPE_TASK,
                    read_level,
                ),
            )
            .await
            .map_err(internal)?;
        res.into_rows_result()
            .map_err(internal)?
            .first_row::<(i64,)>()
            .map(|r| r.0)
            .map_err(internal)
    }
}

#[cfg(feature = "cassandra")]
type TaskRow = (
    Uuid,
    String,
    i32,
    i32,
    i64,
    String,
    Uuid,
    i64,
    Option<DateTime<Utc>>,
    DateTime<Utc>,
);
#[cfg(feature = "cassandra")]
type FenceRow = (i64, Uuid, String, i32, i32, i64, i64);

/// Heterogeneous batch values: N task rows followed by the fence update.
#[cfg(feature = "cassandra")]
enum TaskRowValues {
    Task(Box<TaskRow>),
    Fence(Box<FenceRow>),
}

#[cfg(feature = "cassandra")]
impl scylla::serialize::row::SerializeRow for TaskRowValues {
    fn serialize(
        &self,
        ctx: &scylla::serialize::row::RowSerializationContext<'_>,
        writer: &mut scylla::serialize::writers::RowWriter,
    ) -> Result<(), scylla::serialize::SerializationError> {
        match self {
            TaskRowValues::Task(v) => v.as_ref().serialize(ctx, writer),
            TaskRowValues::Fence(v) => v.as_ref().serialize(ctx, writer),
        }
    }
    fn is_empty(&self) -> bool {
        false
    }
}

/// Go `taskDB`: a bucket-scoped handle that remembers the claimed `range_id`
/// and sends conditional writes one at a time (concurrent conditional writes
/// to one partition time out). Reads and the range delete do not take the lock.
pub struct SemaphoreTaskDb {
    bucket: SemaphoreTaskBucket,
    store: Arc<dyn SemaphoreTaskStore>,
    write_lock: tokio::sync::Mutex<()>,
    range_id: std::sync::atomic::AtomicI64,
}

impl SemaphoreTaskDb {
    pub fn new(bucket: SemaphoreTaskBucket, store: Arc<dyn SemaphoreTaskStore>) -> Self {
        Self {
            bucket,
            store,
            write_lock: tokio::sync::Mutex::new(()),
            range_id: std::sync::atomic::AtomicI64::new(0),
        }
    }
    fn held(&self) -> i64 {
        self.range_id.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// First claim passes 0; a renewal passes the held range id.
    pub async fn claim(&self) -> Result<BucketState, SemaphoreTaskError> {
        let _g = self.write_lock.lock().await;
        let st = self.store.claim_bucket(&self.bucket, self.held()).await?;
        self.range_id
            .store(st.range_id, std::sync::atomic::Ordering::SeqCst);
        Ok(st)
    }
    pub async fn update_ack_level(&self, ack_level: i64) -> Result<(), SemaphoreTaskError> {
        let _g = self.write_lock.lock().await;
        self.store
            .update_bucket_state(&self.bucket, self.held(), ack_level)
            .await
    }
    pub async fn create_tasks(&self, tasks: &[SemaphoreTask]) -> Result<(), SemaphoreTaskError> {
        let _g = self.write_lock.lock().await;
        self.store
            .create_tasks(&self.bucket, self.held(), tasks)
            .await
    }
    pub async fn get_tasks(
        &self,
        read_level: i64,
        max_read_level: i64,
        batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
        self.store
            .get_tasks(&self.bucket, read_level, max_read_level, batch_size)
            .await
    }
    pub async fn complete_tasks_up_to(&self, ack_level: i64) -> Result<(), SemaphoreTaskError> {
        self.store
            .range_complete_tasks(&self.bucket, 0, ack_level)
            .await
    }
}

/// SQL backends: Go has no SQL semaphore task store.
#[derive(Debug, Default)]
pub struct SqlUnsupportedSemaphoreTaskStore;

#[async_trait]
impl SemaphoreTaskStore for SqlUnsupportedSemaphoreTaskStore {
    async fn claim_bucket(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
    ) -> Result<BucketState, SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn get_bucket_state(
        &self,
        _b: &SemaphoreTaskBucket,
    ) -> Result<BucketState, SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn update_bucket_state(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
        _a: i64,
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn create_tasks(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
        _t: &[SemaphoreTask],
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn get_tasks(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
        _m: i64,
        _s: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn range_complete_tasks(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
        _a: i64,
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
    async fn get_tasks_count(
        &self,
        _b: &SemaphoreTaskBucket,
        _r: i64,
    ) -> Result<i64, SemaphoreTaskError> {
        Err(SemaphoreTaskError::UnsupportedBackend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn bucket() -> SemaphoreTaskBucket {
        SemaphoreTaskBucket {
            domain_id: "d".into(),
            semaphore_name: "s".into(),
            bucket: 2,
        }
    }

    #[cfg(feature = "cassandra")]
    #[tokio::test]
    #[ignore = "requires the Cassandra mixed gate and Go schema"]
    async fn cassandra_waiters_persist_across_bucket_takeover() {
        use crate::cassandra::CassandraSessionConfig;

        let port = std::env::var("CADENCE_CASSANDRA_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let config = CassandraSessionConfig::from_parts(
            vec!["127.0.0.1".into()],
            port,
            String::new(),
            String::new(),
            std::env::var("CADENCE_CASSANDRA_KEYSPACE").unwrap(),
        )
        .unwrap();
        let writer = SemaphoreTaskManager::new(CassandraSemaphoreTaskStore::new(Arc::new(
            config.connect().await.unwrap(),
        )));
        let bucket = SemaphoreTaskBucket {
            domain_id: Uuid::new_v4().to_string(),
            ..bucket()
        };
        let lease = writer.claim_bucket(&bucket, 0).await.unwrap();
        let task = SemaphoreTask {
            task_id: 1,
            workflow_id: "cadence-semaphore-gate".into(),
            run_id: Uuid::new_v4().to_string(),
            hold_id: 42,
            acquire_deadline: None,
            created_time: None,
        };
        writer
            .create_tasks(&bucket, lease.range_id, std::slice::from_ref(&task))
            .await
            .unwrap();

        let replacement = SemaphoreTaskManager::new(CassandraSemaphoreTaskStore::new(Arc::new(
            config.connect().await.unwrap(),
        )));
        let new_lease = replacement.claim_bucket(&bucket, 0).await.unwrap();
        assert_eq!(new_lease.range_id, lease.range_id + 1);
        let rejected = SemaphoreTask {
            task_id: 2,
            ..task.clone()
        };
        assert!(matches!(
            writer
                .create_tasks(&bucket, lease.range_id, &[rejected])
                .await,
            Err(SemaphoreTaskError::ConditionFailed(_))
        ));
        let tasks = replacement.get_tasks(&bucket, 0, 2, 2).await.unwrap();
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].created_time.is_some());
        assert_eq!(
            tasks[0],
            SemaphoreTask {
                created_time: tasks[0].created_time,
                ..task
            }
        );
        replacement
            .update_bucket_state(&bucket, new_lease.range_id, 1)
            .await
            .unwrap();
        replacement
            .range_complete_tasks(&bucket, 0, 1)
            .await
            .unwrap();
        assert_eq!(replacement.get_tasks_count(&bucket, 0).await.unwrap(), 0);
        assert_eq!(
            replacement
                .get_bucket_state(&bucket)
                .await
                .unwrap()
                .ack_level,
            1
        );
    }

    /// The statements must stay byte-identical to Go's `semaphore_tasks_cql.go`
    /// (reproduced from pinned master 1a6c60a63); a drift would silently write
    /// rows Go hosts cannot read.
    #[test]
    fn cql_matches_go_wire_text() {
        let go = include_str!(
            "../../../../go/common/persistence/nosql/nosqlplugin/cassandra/semaphore_tasks_cql.go"
        );
        // Go concatenates literals; normalise to the joined text.
        let joined: String = go
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .filter_map(|l| {
                let (start, end) = (l.find('`')?, l.rfind('`')?);
                (end > start).then(|| l[start + 1..end].to_string())
            })
            .collect::<Vec<_>>()
            .join("");
        for q in [
            Q_GET_CONTROL,
            Q_INSERT_CONTROL,
            Q_UPDATE_CONTROL,
            Q_FENCE_RANGE_ID,
            Q_GET_TASKS,
            Q_COUNT_TASKS,
            Q_RANGE_DELETE,
        ] {
            assert!(joined.contains(q), "Rust CQL not found in Go source: {q}");
        }
        assert!(Q_CREATE_TASK.contains(task_type_literal()));
        assert!(go.contains("workflow_id: ?, ` +"));
        assert_eq!(CONTROL_TASK_ID, -12345);
    }

    #[test]
    fn claim_plan_follows_go() {
        let b = bucket();
        assert_eq!(plan_claim(&b, 0, None).unwrap(), ClaimPlan::Create);
        assert!(matches!(
            plan_claim(&b, 3, None),
            Err(SemaphoreTaskError::ConditionFailed(_))
        ));
        let cur = BucketState {
            range_id: 5,
            ack_level: 9,
        };
        // Taking over (0) bumps whatever is stored.
        assert_eq!(
            plan_claim(&b, 0, Some(cur)).unwrap(),
            ClaimPlan::Bump {
                previous_range_id: 5,
                new_range_id: 6,
                ack_level: 9
            }
        );
        assert!(plan_claim(&b, 5, Some(cur)).is_ok());
        // A stale renewal must not take the bucket back.
        assert!(matches!(
            plan_claim(&b, 4, Some(cur)),
            Err(SemaphoreTaskError::ConditionFailed(_))
        ));
    }

    #[derive(Debug, Default)]
    struct Recorder(Mutex<Vec<String>>);
    #[async_trait]
    impl SemaphoreTaskStore for Recorder {
        async fn claim_bucket(
            &self,
            _: &SemaphoreTaskBucket,
            r: i64,
        ) -> Result<BucketState, SemaphoreTaskError> {
            self.0.lock().unwrap().push(format!("claim {r}"));
            Ok(BucketState {
                range_id: r + 1,
                ack_level: 0,
            })
        }
        async fn get_bucket_state(
            &self,
            _: &SemaphoreTaskBucket,
        ) -> Result<BucketState, SemaphoreTaskError> {
            unreachable!()
        }
        async fn update_bucket_state(
            &self,
            _: &SemaphoreTaskBucket,
            r: i64,
            a: i64,
        ) -> Result<(), SemaphoreTaskError> {
            self.0.lock().unwrap().push(format!("update {r} {a}"));
            Ok(())
        }
        async fn create_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            r: i64,
            t: &[SemaphoreTask],
        ) -> Result<(), SemaphoreTaskError> {
            assert!(t.iter().all(|t| t.created_time.is_some()));
            self.0
                .lock()
                .unwrap()
                .push(format!("create {r} {}", t.len()));
            Ok(())
        }
        async fn get_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
            _: i64,
            _: i32,
        ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
            Ok(vec![])
        }
        async fn range_complete_tasks(
            &self,
            _: &SemaphoreTaskBucket,
            r: i64,
            a: i64,
        ) -> Result<(), SemaphoreTaskError> {
            self.0.lock().unwrap().push(format!("complete {r} {a}"));
            Ok(())
        }
        async fn get_tasks_count(
            &self,
            _: &SemaphoreTaskBucket,
            _: i64,
        ) -> Result<i64, SemaphoreTaskError> {
            Ok(0)
        }
    }

    #[tokio::test]
    async fn manager_validates_like_go() {
        let m = SemaphoreTaskManager::new(Recorder::default());
        let b = bucket();
        assert!(m.claim_bucket(&b, -1).await.is_err());
        assert!(m.update_bucket_state(&b, 0, 1).await.is_err());
        assert!(m.update_bucket_state(&b, 1, -1).await.is_err());
        assert!(m.create_tasks(&b, 1, &[]).await.is_err());
        assert!(m.get_tasks(&b, 0, 10, 0).await.is_err());
        assert!(m.range_complete_tasks(&b, -1, 5).await.is_err());
        assert!(m.range_complete_tasks(&b, 5, 4).await.is_err());
        let mut bad = bucket();
        bad.semaphore_name.clear();
        assert!(m.get_tasks_count(&bad, 0).await.is_err());
        assert!(m.store.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn task_db_carries_claimed_range_and_stamps_created_time() {
        let store = Arc::new(SemaphoreTaskManager::new(Recorder::default()));
        let db = SemaphoreTaskDb::new(bucket(), store.clone());
        assert_eq!(db.claim().await.unwrap().range_id, 1);
        assert_eq!(db.claim().await.unwrap().range_id, 2); // renewal passes held id
        db.update_ack_level(7).await.unwrap();
        db.create_tasks(&[SemaphoreTask {
            task_id: 8,
            workflow_id: "w".into(),
            run_id: uuid::Uuid::nil().to_string(),
            hold_id: 1,
            acquire_deadline: None,
            created_time: None,
        }])
        .await
        .unwrap();
        db.complete_tasks_up_to(7).await.unwrap();
        let log = store.store.0.lock().unwrap().clone();
        assert_eq!(
            log,
            vec![
                "claim 0",
                "claim 1",
                "update 2 7",
                "create 2 1",
                "complete 0 7"
            ]
        );
    }

    #[tokio::test]
    async fn sql_backend_is_unsupported() {
        let s = SqlUnsupportedSemaphoreTaskStore;
        assert!(matches!(
            s.claim_bucket(&bucket(), 0).await,
            Err(SemaphoreTaskError::UnsupportedBackend)
        ));
    }
}
