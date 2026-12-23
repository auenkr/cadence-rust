//! SQL visibility writer: port of the write half of
//! `go/common/persistence/sql/sql_visibility_store.go` and the MySQL/Postgres
//! `InsertIntoVisibility` / `ReplaceIntoVisibility` templates.
//! SQL and Cassandra treat upserts containing `CadenceChangeVersion` as a no-op
//! and return `ErrVisibilityOperationNotSupported` for other upserts.
//! Memo serialization is the caller's job (`memo` + `encoding` are written verbatim).
use cadence_persistence::history_contract::PersistenceError;
use cadence_persistence::history_sql_backend::{timestamp, SqlBackend, SqlTx, Value};
use cadence_persistence::history_sql_queries::Dialect;

/// Go `persistence.ErrVisibilityOperationNotSupported` message.
pub const VISIBILITY_OPERATION_NOT_SUPPORTED: &str = "Operation is not supported";

/// Go `sqlplugin.VisibilityRow` (times are unix nanoseconds, `<= 0` is Go's zero time).
#[derive(Clone, Debug, Default)]
pub struct VisibilityWriteRow {
    pub domain_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub start_time: i64,
    pub execution_time: i64,
    pub workflow_type_name: String,
    pub memo: Vec<u8>,
    pub encoding: String,
    pub is_cron: bool,
    pub cron_schedule: String,
    pub num_clusters: i16,
    pub update_time: i64,
    pub shard_id: i64,
    pub execution_status: i32,
    pub scheduled_execution_time: i64,
    /// closed rows only: (close_time nanos, close_status, history_length)
    pub closed: Option<(i64, i32, i64)>,
    /// Cassandra only (Go `TaskList`).
    pub task_list: String,
    /// Cassandra only: workflow timeout seconds (open row TTL base).
    pub workflow_timeout_seconds: i64,
    /// Cassandra only: closed row retention seconds (`0` = Go default one day).
    pub retention_seconds: i64,
    /// Advanced visibility only (Go request `TaskID`, used as the document version).
    pub task_id: i64,
    /// Advanced visibility only: the request's `ExecutionStatus` as passed (the SQL store
    /// derives `execution_status` from the close status instead).
    pub request_execution_status: i32,
    pub cluster_attribute_scope: String,
    pub cluster_attribute_name: String,
    /// Search attributes (raw encoded values).
    pub search_attributes: std::collections::BTreeMap<String, Vec<u8>>,
}

impl VisibilityWriteRow {
    /// Go `IsNopUpsertWorkflowRequest`, used by the SQL and Cassandra visibility stores.
    fn is_noop_db_upsert(&self) -> bool {
        self.search_attributes.contains_key("CadenceChangeVersion")
    }
}

/// Visibility writes used by the transfer / timer executors (SQL, Cassandra or ES/Kafka store).
#[async_trait::async_trait]
pub trait VisibilityWriter: Send + Sync {
    async fn record_started_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError>;
    async fn record_closed_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError>;
    fn record_uninitialized(&self) -> Result<(), PersistenceError>;
    fn upsert(&self) -> Result<(), PersistenceError>;
    async fn delete_async(&self, domain_id: String, run_id: String)
        -> Result<(), PersistenceError>;
    /// Go `RecordWorkflowExecutionUninitialized` (row-carrying form used by the ES store).
    async fn record_uninitialized_row(
        &self,
        _row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        self.record_uninitialized()
    }
    /// Go `UpsertWorkflowExecution`.
    async fn upsert_row(&self, _row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.upsert()
    }
    /// Go `DeleteWorkflowExecution` (ES needs workflowID and the task id as document version).
    async fn delete_row(
        &self,
        domain_id: String,
        _workflow_id: String,
        run_id: String,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.delete_async(domain_id, run_id).await
    }
}

#[async_trait::async_trait]
impl VisibilityWriter for SqlVisibilityWriter {
    async fn record_started_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        SqlVisibilityWriter::record_started_async(self, row).await
    }
    async fn record_closed_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        SqlVisibilityWriter::record_closed_async(self, row).await
    }
    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        SqlVisibilityWriter::record_uninitialized(self)
    }
    fn upsert(&self) -> Result<(), PersistenceError> {
        SqlVisibilityWriter::upsert(self)
    }
    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        if row.is_noop_db_upsert() {
            return Ok(());
        }
        self.upsert()
    }
    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        SqlVisibilityWriter::delete_async(self, domain_id, run_id).await
    }
}

/// Go `nosqlVisibilityStore` write half over the Cassandra visibility keyspace.
#[derive(Clone)]
pub struct CassandraVisibilityWriter {
    store: cadence_persistence::history_visibility_cassandra::CassandraVisibilityStore,
}

impl CassandraVisibilityWriter {
    pub fn new(
        store: cadence_persistence::history_visibility_cassandra::CassandraVisibilityStore,
    ) -> Self {
        Self { store }
    }
}

/// Go `openExecutionTTLBuffer` / `defaultCloseTTLSeconds` (seconds).
const OPEN_EXECUTION_TTL_BUFFER: i64 = 86_400;
const DEFAULT_CLOSE_TTL_SECONDS: i64 = 86_400;

pub struct MongoVisibilityWriter {
    store: std::sync::Arc<cadence_persistence::mongodb::MongoVisibilityStore>,
}

impl MongoVisibilityWriter {
    pub fn new(store: std::sync::Arc<cadence_persistence::mongodb::MongoVisibilityStore>) -> Self {
        Self { store }
    }
}

fn basic_visibility_row(
    row: VisibilityWriteRow,
) -> cadence_persistence::visibility_reader::VisibilityRow {
    cadence_persistence::visibility_reader::VisibilityRow {
        workflow_id: row.workflow_id,
        run_id: row.run_id,
        start_time_us: row.start_time.div_euclid(1000),
        execution_time_us: row.execution_time.div_euclid(1000),
        workflow_type_name: row.workflow_type_name,
        memo: row.memo,
        encoding: row.encoding,
        is_cron: row.is_cron,
        update_time_us: row.update_time.div_euclid(1000),
        shard_id: row.shard_id as i32,
        close_time_us: row.closed.map(|(time, _, _)| time.div_euclid(1000)),
        close_status: row.closed.map(|(_, status, _)| status),
        history_length: row.closed.map(|(_, _, len)| len),
    }
}

fn basic_visibility_error(
    error: cadence_persistence::visibility_reader::VisibilityError,
) -> PersistenceError {
    use cadence_persistence::visibility_reader::VisibilityError as E;
    match error {
        E::BadRequest(message) => PersistenceError::InvalidPersistenceRequest(message),
        E::EntityNotExists(message) => PersistenceError::EntityNotExists(message),
        E::DbUnavailable(message) => PersistenceError::DbUnavailable(message),
        E::Timeout(message) => PersistenceError::Timeout(message),
        E::ServiceBusy(message) => PersistenceError::ServiceBusy(message),
        error => PersistenceError::Internal(error.to_string()),
    }
}

#[async_trait::async_trait]
impl VisibilityWriter for MongoVisibilityWriter {
    async fn record_started_async(
        &self,
        mut row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let ttl = row
            .workflow_timeout_seconds
            .saturating_add(OPEN_EXECUTION_TTL_BUFFER)
            .max(0) as u64;
        let domain = std::mem::take(&mut row.domain_id);
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            store
                .record_started(
                    &domain,
                    basic_visibility_row(row),
                    Some(std::time::Duration::from_secs(ttl)),
                )
                .map_err(basic_visibility_error)
        })
        .await
        .map_err(join_err)?
    }

    async fn record_closed_async(
        &self,
        mut row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let retention = if row.retention_seconds > 0 {
            row.retention_seconds
        } else {
            DEFAULT_CLOSE_TTL_SECONDS
        };
        let domain = std::mem::take(&mut row.domain_id);
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            store
                .record_closed(
                    &domain,
                    basic_visibility_row(row),
                    Some(std::time::Duration::from_secs(retention as u64)),
                )
                .map_err(basic_visibility_error)
        })
        .await
        .map_err(join_err)?
    }

    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        Err(PersistenceError::Internal(
            VISIBILITY_OPERATION_NOT_SUPPORTED.into(),
        ))
    }

    fn upsert(&self) -> Result<(), PersistenceError> {
        Err(PersistenceError::Internal(
            VISIBILITY_OPERATION_NOT_SUPPORTED.into(),
        ))
    }

    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        if row.is_noop_db_upsert() {
            return Ok(());
        }
        self.upsert()
    }

    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        use cadence_persistence::visibility_reader::VisibilityStore;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            store
                .admin_delete(&domain_id, &run_id)
                .map_err(basic_visibility_error)
        })
        .await
        .map_err(join_err)?
    }
}

#[cfg(feature = "dynamodb")]
pub struct DynamoVisibilityWriter {
    store: std::sync::Arc<cadence_persistence::dynamodb::DynamoVisibilityStore>,
}

#[cfg(feature = "dynamodb")]
impl DynamoVisibilityWriter {
    pub fn new(
        store: std::sync::Arc<cadence_persistence::dynamodb::DynamoVisibilityStore>,
    ) -> Self {
        Self { store }
    }
}

#[cfg(feature = "dynamodb")]
#[async_trait::async_trait]
impl VisibilityWriter for DynamoVisibilityWriter {
    async fn record_started_async(
        &self,
        mut row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let ttl = row
            .workflow_timeout_seconds
            .saturating_add(OPEN_EXECUTION_TTL_BUFFER)
            .max(0) as u64;
        let domain = std::mem::take(&mut row.domain_id);
        self.store
            .record_started(
                &domain,
                basic_visibility_row(row),
                std::time::Duration::from_secs(ttl),
            )
            .await
            .map_err(basic_visibility_error)
    }

    async fn record_closed_async(
        &self,
        mut row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let retention = if row.retention_seconds > 0 {
            row.retention_seconds
        } else {
            DEFAULT_CLOSE_TTL_SECONDS
        };
        let domain = std::mem::take(&mut row.domain_id);
        self.store
            .record_closed(
                &domain,
                basic_visibility_row(row),
                std::time::Duration::from_secs(retention as u64),
            )
            .await
            .map_err(basic_visibility_error)
    }

    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        self.upsert()
    }

    fn upsert(&self) -> Result<(), PersistenceError> {
        Err(PersistenceError::Internal(
            VISIBILITY_OPERATION_NOT_SUPPORTED.into(),
        ))
    }

    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        if row.is_noop_db_upsert() {
            return Ok(());
        }
        self.upsert()
    }

    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.store
            .delete_run(&domain_id, &run_id)
            .await
            .map_err(basic_visibility_error)
    }
}

fn cassandra_row(
    row: &VisibilityWriteRow,
) -> cadence_persistence::history_visibility_cassandra::CassandraVisibilityRow {
    let (close_time, status, history_length) = row.closed.unwrap_or((0, 0, 0));
    cadence_persistence::history_visibility_cassandra::CassandraVisibilityRow {
        domain_id: row.domain_id.clone(),
        workflow_id: row.workflow_id.clone(),
        run_id: row.run_id.clone(),
        type_name: row.workflow_type_name.clone(),
        start_time: row.start_time,
        execution_time: row.execution_time,
        memo: row.memo.clone(),
        encoding: row.encoding.clone(),
        task_list: row.task_list.clone(),
        is_cron: row.is_cron,
        num_clusters: row.num_clusters as i32,
        update_time: row.update_time,
        shard_id: row.shard_id as i32,
        execution_status: row.execution_status,
        cron_schedule: row.cron_schedule.clone(),
        scheduled_execution_time: row.scheduled_execution_time,
        close_time,
        status,
        history_length,
    }
}

fn join_err(e: tokio::task::JoinError) -> PersistenceError {
    PersistenceError::Internal(e.to_string())
}

#[async_trait::async_trait]
impl VisibilityWriter for CassandraVisibilityWriter {
    async fn record_started_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            store.insert_visibility(
                row.workflow_timeout_seconds + OPEN_EXECUTION_TTL_BUFFER,
                &cassandra_row(&row),
            )
        })
        .await
        .map_err(join_err)?
    }
    async fn record_closed_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        if row.closed.is_none() {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "missing one of {closeStatus, closeTime, historyLength} params".into(),
            ));
        }
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let retention = if row.retention_seconds == 0 {
                DEFAULT_CLOSE_TTL_SECONDS
            } else {
                row.retention_seconds
            };
            store.update_visibility(retention, &cassandra_row(&row))
        })
        .await
        .map_err(join_err)?
    }
    /// Go nosql store: not implemented (ES only), returns nil.
    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        Ok(())
    }
    /// Go nosql store: `ErrVisibilityOperationNotSupported`.
    fn upsert(&self) -> Result<(), PersistenceError> {
        Err(PersistenceError::Internal(
            VISIBILITY_OPERATION_NOT_SUPPORTED.into(),
        ))
    }
    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        if row.is_noop_db_upsert() {
            return Ok(());
        }
        self.upsert()
    }
    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || store.delete_visibility(&domain_id, &run_id))
            .await
            .map_err(join_err)?
    }
}

/// Go `minMySQLDateTime`.
const MIN_MYSQL_DATETIME_SECONDS: i64 = -30_610_224_000;
/// 0001-01-01T00:00:00Z, Go's zero `time.Time`, in unix seconds.
const GO_ZERO_SECONDS: i64 = -62_135_596_800;

fn seconds_value(secs: i64) -> Result<Value, PersistenceError> {
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|v| Value::Timestamp(v.naive_utc()))
        .ok_or_else(|| PersistenceError::Internal("SQL timestamp out of range".into()))
}

fn time_value(dialect: Dialect, nanos: i64) -> Result<Value, PersistenceError> {
    if nanos > 0 {
        return timestamp(nanos);
    }
    match dialect {
        Dialect::MySql => seconds_value(MIN_MYSQL_DATETIME_SECONDS),
        Dialect::Postgres => seconds_value(GO_ZERO_SECONDS),
    }
}

const COLS_STARTED: &str = "domain_id, workflow_id, run_id, start_time, execution_time, workflow_type_name, memo, encoding, is_cron, num_clusters, update_time, shard_id, execution_status, cron_schedule, scheduled_execution_time";
const COLS_CLOSED: &str = "domain_id, workflow_id, run_id, start_time, execution_time, workflow_type_name, close_time, close_status, history_length, memo, encoding, is_cron, num_clusters, update_time, shard_id, execution_status, cron_schedule, scheduled_execution_time";

/// `bool_idx` / `small_idx` are the 1-based positions of the `is_cron` (BOOLEAN) and
/// `num_clusters` (SMALLINT) columns; Postgres needs explicit casts because the
/// driver adapter only binds integers.
fn placeholders(dialect: Dialect, n: usize, bool_idx: usize, small_idx: usize) -> String {
    (1..=n)
        .map(|i| match dialect {
            Dialect::MySql => "?".to_string(),
            Dialect::Postgres if i == bool_idx => format!("${i}::int::boolean"),
            Dialect::Postgres if i == small_idx => format!("${i}::int::smallint"),
            Dialect::Postgres => format!("${i}"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn started_sql(dialect: Dialect) -> String {
    match dialect {
        Dialect::MySql => format!(
            "INSERT IGNORE INTO executions_visibility ({COLS_STARTED}) VALUES ({})",
            placeholders(dialect, 15, 9, 10)
        ),
        Dialect::Postgres => format!(
            "INSERT INTO executions_visibility ({COLS_STARTED}) VALUES ({}) ON CONFLICT (domain_id, run_id) DO NOTHING",
            placeholders(dialect, 15, 9, 10)
        ),
    }
}

fn closed_sql(dialect: Dialect) -> String {
    match dialect {
        Dialect::MySql => format!(
            "REPLACE INTO executions_visibility ({COLS_CLOSED}) VALUES ({})",
            placeholders(dialect, 18, 12, 13)
        ),
        Dialect::Postgres => format!(
            "INSERT INTO executions_visibility ({COLS_CLOSED}) VALUES ({}) ON CONFLICT (domain_id, run_id) DO UPDATE SET workflow_id = excluded.workflow_id, start_time = excluded.start_time, execution_time = excluded.execution_time, workflow_type_name = excluded.workflow_type_name, close_time = excluded.close_time, close_status = excluded.close_status, history_length = excluded.history_length, memo = excluded.memo, encoding = excluded.encoding, is_cron = excluded.is_cron, num_clusters = excluded.num_clusters, update_time = excluded.update_time, shard_id = excluded.shard_id, execution_status = excluded.execution_status, cron_schedule = excluded.cron_schedule, scheduled_execution_time = excluded.scheduled_execution_time",
            placeholders(dialect, 18, 12, 13)
        ),
    }
}

fn bool_value(_dialect: Dialect, v: bool) -> Value {
    Value::I32(v as i32)
}

/// Visibility store writer over the shared SQL backend (blocking driver; callers
/// on async paths should use `spawn_blocking` or the async methods below).
#[derive(Clone)]
pub struct SqlVisibilityWriter {
    backend: SqlBackend,
}

impl SqlVisibilityWriter {
    pub fn new(backend: SqlBackend) -> Self {
        Self { backend }
    }

    /// Go `RecordWorkflowExecutionStarted` (`InsertIntoVisibility`: keep an existing row).
    pub fn record_started(&self, row: &VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.record_started_params(
            row.domain_id.clone(),
            row.workflow_id.clone(),
            row.run_id.clone(),
            row.start_time,
            row.execution_time,
            row.workflow_type_name.clone(),
            row.memo.clone(),
            row.encoding.clone(),
            row.is_cron,
            row.num_clusters,
            row.update_time,
            row.shard_id,
            row.execution_status,
            row.cron_schedule.clone(),
            row.scheduled_execution_time,
        )
    }

    fn record_started_owned(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.record_started_params(
            row.domain_id,
            row.workflow_id,
            row.run_id,
            row.start_time,
            row.execution_time,
            row.workflow_type_name,
            row.memo,
            row.encoding,
            row.is_cron,
            row.num_clusters,
            row.update_time,
            row.shard_id,
            row.execution_status,
            row.cron_schedule,
            row.scheduled_execution_time,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_started_params(
        &self,
        domain_id: String,
        workflow_id: String,
        run_id: String,
        start_time: i64,
        execution_time: i64,
        workflow_type_name: String,
        memo: Vec<u8>,
        encoding: String,
        is_cron: bool,
        num_clusters: i16,
        update_time: i64,
        shard_id: i64,
        execution_status: i32,
        cron_schedule: String,
        scheduled_execution_time: i64,
    ) -> Result<(), PersistenceError> {
        let d = self.backend.dialect();
        let params = vec![
            Value::Text(domain_id),
            Value::Text(workflow_id),
            Value::Text(run_id),
            time_value(d, start_time)?,
            time_value(d, execution_time)?,
            Value::Text(workflow_type_name),
            Value::Bytes(memo),
            Value::Text(encoding),
            bool_value(d, is_cron),
            Value::I32(num_clusters as i32),
            time_value(d, update_time)?,
            Value::I64(shard_id),
            Value::I32(execution_status),
            Value::Text(cron_schedule),
            time_value(d, scheduled_execution_time)?,
        ];
        let sql = started_sql(d);
        self.backend
            .autocommit_once(|tx: &mut dyn SqlTx| tx.execute_owned(&sql, params))
            .map(|_| ())
    }

    /// Go `RecordWorkflowExecutionClosed` (`ReplaceIntoVisibility`); fails with the
    /// Go `errCloseParams` condition when the row carries no close data.
    pub fn record_closed(&self, row: &VisibilityWriteRow) -> Result<(), PersistenceError> {
        let (close_time, close_status, history_length) = row.closed.ok_or_else(|| {
            PersistenceError::InvalidPersistenceRequest(
                "missing one of {closeStatus, closeTime, historyLength} params".into(),
            )
        })?;
        self.record_closed_values(
            row.domain_id.clone(), row.workflow_id.clone(), row.run_id.clone(),
            row.start_time, row.execution_time, row.workflow_type_name.clone(), close_time,
            close_status, history_length, row.memo.clone(), row.encoding.clone(), row.is_cron,
            row.num_clusters, row.update_time, row.shard_id, row.execution_status,
            row.cron_schedule.clone(), row.scheduled_execution_time,
        )
    }

    fn record_closed_owned(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        let (close_time, close_status, history_length) = row.closed.ok_or_else(|| {
            PersistenceError::InvalidPersistenceRequest(
                "missing one of {closeStatus, closeTime, historyLength} params".into(),
            )
        })?;
        self.record_closed_values(
            row.domain_id, row.workflow_id, row.run_id, row.start_time, row.execution_time,
            row.workflow_type_name, close_time, close_status, history_length, row.memo,
            row.encoding, row.is_cron, row.num_clusters, row.update_time, row.shard_id,
            row.execution_status, row.cron_schedule, row.scheduled_execution_time,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_closed_values(
        &self, domain_id: String, workflow_id: String, run_id: String, start_time: i64,
        execution_time: i64, workflow_type_name: String, close_time: i64, close_status: i32,
        history_length: i64, memo: Vec<u8>, encoding: String, is_cron: bool, num_clusters: i16,
        update_time: i64, shard_id: i64, execution_status: i32, cron_schedule: String,
        scheduled_execution_time: i64,
    ) -> Result<(), PersistenceError> {
        let d = self.backend.dialect();
        let params = vec![
            Value::Text(domain_id),
            Value::Text(workflow_id),
            Value::Text(run_id),
            time_value(d, start_time)?,
            time_value(d, execution_time)?,
            Value::Text(workflow_type_name),
            time_value(d, close_time)?,
            Value::I32(close_status),
            Value::I64(history_length),
            Value::Bytes(memo),
            Value::Text(encoding),
            bool_value(d, is_cron),
            Value::I32(num_clusters as i32),
            time_value(d, update_time)?,
            Value::I64(shard_id),
            Value::I32(execution_status),
            Value::Text(cron_schedule),
            time_value(d, scheduled_execution_time)?,
        ];
        let sql = closed_sql(d);
        let affected = self
            .backend
            .autocommit_once(|tx: &mut dyn SqlTx| tx.execute_owned(&sql, params))?;
        if affected > 2 {
            // either adds a new row or deletes the old row and adds a new row
            return Err(PersistenceError::Internal(format!(
                "RecordWorkflowExecutionClosed unexpected numRows ({affected}) updated"
            )));
        }
        Ok(())
    }

    /// Go `RecordWorkflowExecutionUninitialized`: no-op for SQL.
    pub fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        Ok(())
    }

    /// Go `UpsertWorkflowExecution`: not supported by the SQL visibility store.
    pub fn upsert(&self) -> Result<(), PersistenceError> {
        Err(PersistenceError::Internal(
            VISIBILITY_OPERATION_NOT_SUPPORTED.into(),
        ))
    }

    /// Go `DeleteWorkflowExecution` (`DeleteFromVisibility`).
    pub fn delete(&self, domain_id: &str, run_id: &str) -> Result<(), PersistenceError> {
        self.backend.delete_visibility(domain_id, run_id)
    }

    pub async fn record_started_async(
        &self,
        row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let w = self.clone();
        tokio::task::spawn_blocking(move || w.record_started_owned(row))
            .await
            .map_err(|e| PersistenceError::Internal(e.to_string()))?
    }

    pub async fn record_closed_async(
        &self,
        row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        let w = self.clone();
        tokio::task::spawn_blocking(move || w.record_closed_owned(row))
            .await
            .map_err(|e| PersistenceError::Internal(e.to_string()))?
    }

    pub async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        let w = self.clone();
        tokio::task::spawn_blocking(move || w.delete(&domain_id, &run_id))
            .await
            .map_err(|e| PersistenceError::Internal(e.to_string()))?
    }
}

/// Go `ratelimited.NewVisibilityManager` around the History visibility store.
pub struct RateLimitedVisibilityWriter {
    inner: std::sync::Arc<dyn VisibilityWriter>,
    limiter: std::sync::Arc<cadence_persistence::rate_limited::PersistenceLimiter>,
}

impl RateLimitedVisibilityWriter {
    pub fn wrap(
        inner: std::sync::Arc<dyn VisibilityWriter>,
        limiter: Option<std::sync::Arc<cadence_persistence::rate_limited::PersistenceLimiter>>,
    ) -> std::sync::Arc<dyn VisibilityWriter> {
        match limiter {
            Some(limiter) => std::sync::Arc::new(Self { inner, limiter }),
            None => inner,
        }
    }
    fn check(&self) -> Result<(), PersistenceError> {
        if self.limiter.allow() {
            Ok(())
        } else {
            Err(PersistenceError::ServiceBusy(
                cadence_persistence::rate_limited::PERSISTENCE_LIMIT_EXCEEDED.to_owned(),
            ))
        }
    }
}

#[async_trait::async_trait]
impl VisibilityWriter for RateLimitedVisibilityWriter {
    async fn record_started_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner.record_started_async(row).await
    }
    async fn record_closed_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner.record_closed_async(row).await
    }
    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        // Sync no-op variant: no store call, Go charges only real manager calls.
        self.inner.record_uninitialized()
    }
    fn upsert(&self) -> Result<(), PersistenceError> {
        self.inner.upsert()
    }
    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner.delete_async(domain_id, run_id).await
    }
    async fn record_uninitialized_row(
        &self,
        row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner.record_uninitialized_row(row).await
    }
    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner.upsert_row(row).await
    }
    async fn delete_row(
        &self,
        domain_id: String,
        workflow_id: String,
        run_id: String,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.check()?;
        self.inner
            .delete_row(domain_id, workflow_id, run_id, task_id)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_templates_match_go_shapes() {
        assert!(started_sql(Dialect::MySql).starts_with("INSERT IGNORE INTO executions_visibility"));
        assert!(
            started_sql(Dialect::Postgres).ends_with("ON CONFLICT (domain_id, run_id) DO NOTHING")
        );
        assert!(closed_sql(Dialect::MySql).starts_with("REPLACE INTO executions_visibility"));
        assert!(closed_sql(Dialect::Postgres).contains("$18"));
        assert_eq!(placeholders(Dialect::MySql, 3, 0, 0), "?, ?, ?");
    }

    #[test]
    fn zero_times_map_to_min_datetime() {
        assert!(time_value(Dialect::MySql, 0).is_ok());
        assert!(time_value(Dialect::Postgres, 0).is_ok());
        assert!(time_value(Dialect::MySql, 1_700_000_000_000_000_000).is_ok());
    }

    /// Mirrors Go persistence-tests DBVisibilityPersistenceSuite (TestBasicVisibility,
    /// TestFilteringByWorkflowID, TestGetClosedExecution, TestDelete) on go/schema/sqlite.
    #[tokio::test]
    async fn sqlite_visibility_conformance_on_go_schema() {
        use cadence_persistence::history_sql_sqlite::SqlitePool;
        use cadence_persistence::history_sqlite_stores::SqliteReadStore;
        use cadence_persistence::visibility_reader::{VisibilityFilter, VisibilityStore};
        let pool =
            SqlitePool::open("", "rwc", std::time::Duration::from_secs(60), "memory").unwrap();
        let backend = SqlBackend::sqlite(std::sync::Arc::new(pool));
        backend
            .autocommit(|tx| {
                for stmt in include_str!("../../../../../../go/schema/sqlite/visibility/schema.sql")
                    .split(';')
                {
                    if !stmt.trim().is_empty() {
                        tx.execute(stmt, &[])?;
                    }
                }
                Ok(())
            })
            .unwrap();
        let writer = SqlVisibilityWriter::new(backend.clone());
        let reader = SqliteReadStore::new(backend);
        let domain = "8f2d0a8e-0a3b-4b6c-9c4c-1d2e3f405162";
        let start = 1_700_000_000_123_456_000i64;
        let row = |wf: &str, run: &str| VisibilityWriteRow {
            domain_id: domain.into(),
            workflow_id: wf.into(),
            run_id: run.into(),
            start_time: start,
            execution_time: start,
            workflow_type_name: "visibility-workflow".into(),
            encoding: "thriftrw".into(),
            update_time: start,
            ..Default::default()
        };
        let r1 = row("vis-wf-1", "11111111-1111-4111-8111-111111111111");
        let r2 = row("vis-wf-2", "22222222-2222-4222-8222-222222222222");
        writer.record_started(&r1).unwrap();
        writer.record_started(&r2).unwrap();
        // InsertIntoVisibility keeps the existing row.
        writer.record_started(&r1).unwrap();
        let filter = |closed: bool, wf: Option<&str>| VisibilityFilter {
            domain_id: domain.into(),
            closed,
            workflow_id: wf.map(Into::into),
            min_start_time_us: start / 1000 - 10_000_000,
            max_start_time_us: start / 1000 + 10_000_000,
            page_size: 10,
            ..Default::default()
        };
        let open = reader.select(&filter(false, None)).unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(open[0].start_time_us, start / 1000);
        let one = reader.select(&filter(false, Some("vis-wf-2"))).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].run_id, r2.run_id);
        let closed_row = VisibilityWriteRow {
            closed: Some((start + 5_000_000_000, 1, 7)),
            ..r1.clone()
        };
        writer.record_closed(&closed_row).unwrap();
        assert_eq!(reader.select(&filter(false, None)).unwrap().len(), 1);
        let closed = reader.select(&filter(true, None)).unwrap();
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].close_status, Some(1));
        assert_eq!(closed[0].history_length, Some(7));
        assert_eq!(
            closed[0].close_time_us,
            Some((start + 5_000_000_000) / 1000)
        );
        let got = reader.get_closed(domain, &r1.run_id).unwrap().unwrap();
        assert_eq!(got.workflow_id, "vis-wf-1");
        assert!(reader.get_closed(domain, &r2.run_id).unwrap().is_none());
        reader.admin_delete(domain, &r1.run_id).unwrap();
        assert!(reader.get_closed(domain, &r1.run_id).unwrap().is_none());
    }
}
