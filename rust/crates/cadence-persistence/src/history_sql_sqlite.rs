//! SQLite variant of the shared History SQL layer, ported from Go
//! `common/persistence/sql/sqlplugin/sqlite`.
//!
//! Go's sqlite plugin embeds `*mysql.DB` and reuses every MySQL query except a
//! few overrides (no `FOR UPDATE`/`LOCK IN SHARE MODE`, `INSERT OR IGNORE`,
//! batched deletes through a `rowid IN (SELECT ... LIMIT ?)` subquery), with a
//! no-op time converter and `_timefmt` fixed-width UTC nanosecond DATETIMEs.
//! The Rust stores reuse the MySQL statements the same way: the SQLite
//! backend reports [`Dialect::MySql`](crate::history_sql_queries::Dialect) and
//! this adapter applies Go's overrides to each statement before running it.
use crate::{
    history_contract::PersistenceError,
    history_sql_backend::{internal, Column, SqlTx, Value},
};
use rusqlite::{
    types::{ToSqlOutput, ValueRef},
    Connection, ToSql,
};
use std::{
    borrow::Cow,
    sync::{Arc, Mutex},
    time::Duration,
};

/// Go mysql `minMySQLDateTime` (1000-01-01T00:00:00Z). The shared MySQL code
/// binds it for zero times; Go's sqlite converter is a no-op, so the zero
/// time `0001-01-01` is stored instead.
const MIN_MYSQL_DATETIME_SECONDS: i64 = -30_610_224_000;
const GO_ZERO_SECONDS: i64 = -62_135_596_800;
// Keep the recurring execution, event and queue statements on each serialized
// connection so the interleaved operations do not repeatedly compile SQL.
const STATEMENT_CACHE_CAPACITY: usize = 64;

/// One shared connection per database, like Go's `createSharedDBConn` with
/// the default `SetMaxOpenConns(1)`.
pub struct SqlitePool {
    connection: Mutex<Connection>,
}

type ReadJob = Box<dyn FnOnce() + Send>;

/// Runs one admitted mutable-state read on a dedicated thread. All other SQL
/// callers still share the existing SQLite connection and mutex with this job.
pub(crate) struct SqliteReadExecutor {
    admission: Arc<tokio::sync::Semaphore>,
    jobs: Option<std::sync::mpsc::SyncSender<ReadJob>>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl SqliteReadExecutor {
    pub(crate) fn start() -> std::io::Result<Self> {
        let (jobs, receiver) = std::sync::mpsc::sync_channel::<ReadJob>(1);
        let worker = std::thread::Builder::new()
            .name("history-sqlite-read".into())
            .spawn(move || {
                while let Ok(job) = receiver.recv() {
                    job();
                }
            })?;
        Ok(Self {
            admission: Arc::new(tokio::sync::Semaphore::new(1)),
            jobs: Some(jobs),
            worker: Some(worker),
        })
    }

    pub(crate) async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce() -> Result<T, PersistenceError> + Send + 'static,
    ) -> Result<T, PersistenceError> {
        let slot = self
            .admission
            .clone()
            .acquire_owned()
            .await
            .map_err(internal)?;
        let (reply, result) = tokio::sync::oneshot::channel();
        self.jobs
            .as_ref()
            .expect("executor owns its sender until drop")
            .try_send(Box::new(move || {
                let _slot = slot;
                if !reply.is_closed() {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(read));
                    let _ = reply.send(outcome);
                }
            }))
            .map_err(internal)?;
        match result.await.map_err(internal)? {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

impl Drop for SqliteReadExecutor {
    fn drop(&mut self) {
        drop(self.jobs.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl std::fmt::Debug for SqlitePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SqlitePool")
    }
}

impl SqlitePool {
    /// Opens the datastore with Go's DSN defaults (`mode`, `busy_timeout`,
    /// `journal_mode`, see `sqlite/dsn.go`).
    pub fn open(
        database_name: &str,
        mode: &str,
        busy_timeout: Duration,
        journal_mode: &str,
    ) -> Result<Self, String> {
        let flags = match mode {
            "rw" => rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
            "rwc" => {
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                    | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
            }
            "ro" => rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            other => return Err(format!("unsupported SQLite URI mode {other:?}")),
        };
        let journal_mode = journal_mode.to_ascii_lowercase();
        if !matches!(
            journal_mode.as_str(),
            "delete" | "truncate" | "persist" | "memory" | "wal" | "off"
        ) {
            return Err(format!("unsupported SQLite journal_mode {journal_mode:?}"));
        }
        let uri = if database_name.is_empty() {
            "file::memory:".to_string()
        } else {
            format!("file:{database_name}?mode={mode}")
        };
        let connection = Connection::open_with_flags(
            uri,
            flags
                | rusqlite::OpenFlags::SQLITE_OPEN_URI
                | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| e.to_string())?;
        connection
            .busy_timeout(busy_timeout)
            .map_err(|e| e.to_string())?;
        let _: String = connection
            .query_row(
                &format!("PRAGMA journal_mode = {journal_mode}"),
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        connection.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
        Ok(Self::from_connection(connection))
    }

    pub fn from_connection(connection: Connection) -> Self {
        Self {
            connection: Mutex::new(connection),
        }
    }

    /// Runs `run` without an explicit transaction (Go non-tx `ExecContext`).
    pub fn autocommit<T>(
        &self,
        run: impl FnOnce(&mut dyn SqlTx) -> Result<T, PersistenceError>,
    ) -> Result<T, PersistenceError> {
        let connection = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        let mut tx = SqliteTx {
            connection: &connection,
        };
        run(&mut tx)
    }

    /// Runs `run` in one transaction. `BEGIN IMMEDIATE` takes the write lock
    /// up front so another connection on the same file (Matching's task
    /// store) cannot deadlock a read-then-write upgrade; busy_timeout then
    /// waits instead of failing.
    pub fn transaction<T>(
        &self,
        run: impl FnOnce(&mut dyn SqlTx) -> Result<T, PersistenceError>,
    ) -> Result<T, PersistenceError> {
        let mut connection = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        let transaction = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(sqlite_error)?;
        let result = {
            let mut tx = SqliteTx {
                connection: &transaction,
            };
            run(&mut tx)?
        };
        transaction.commit().map_err(sqlite_error)?;
        Ok(result)
    }
}

/// Go `sqlite.DB.IsDupEntryError` / `IsTimeoutError`.
pub fn sqlite_error(error: rusqlite::Error) -> PersistenceError {
    if let rusqlite::Error::SqliteFailure(failure, _) = &error {
        match failure.extended_code {
            rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
            | rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY => {
                return PersistenceError::ConditionFailed(error.to_string());
            }
            _ => {}
        }
        if matches!(
            failure.code,
            rusqlite::ErrorCode::DatabaseBusy
                | rusqlite::ErrorCode::DatabaseLocked
                | rusqlite::ErrorCode::OperationInterrupted
        ) {
            return PersistenceError::Timeout(error.to_string());
        }
    }
    internal(error)
}

/// Applies Go's sqlite query overrides to a MySQL statement.
pub fn sqlite_sql(mysql: &str) -> String {
    sqlite_statement(mysql).into_owned()
}

fn sqlite_statement(mysql: &str) -> Cow<'_, str> {
    let mut sql = Cow::Borrowed(mysql);
    for (from, to) in [
        (" FOR UPDATE", ""),
        (" LOCK IN SHARE MODE", ""),
        ("INSERT IGNORE INTO", "INSERT OR IGNORE INTO"),
    ] {
        if sql.contains(from) {
            sql = Cow::Owned(sql.replace(from, to));
        }
    }
    // `DELETE FROM t WHERE c [ORDER BY o] LIMIT ?` ->
    // `DELETE FROM t WHERE rowid IN (SELECT rowid FROM t WHERE c [ORDER BY o] LIMIT ?)`
    if let Some(rest) = sql.strip_prefix("DELETE FROM ") {
        if let (Some(table_end), Some(_)) = (rest.find(' '), rest.find(" LIMIT ")) {
            let table = &rest[..table_end];
            let tail = rest[table_end..].trim_start();
            if let Some(cond) = tail.strip_prefix("WHERE ") {
                sql = Cow::Owned(format!(
                    "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE {})",
                    cond.trim_end().trim_end_matches(';')
                ));
            }
        }
    }
    sql
}

/// Go's `_timefmt=2006-01-02T15:04:05.000000000Z07:00` text, UTC.
pub fn format_datetime(value: &chrono::NaiveDateTime) -> String {
    let value = if value.and_utc().timestamp() == MIN_MYSQL_DATETIME_SECONDS
        && value.and_utc().timestamp_subsec_nanos() == 0
    {
        chrono::DateTime::from_timestamp(GO_ZERO_SECONDS, 0)
            .expect("go zero time")
            .naive_utc()
    } else {
        *value
    };
    value.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string()
}

/// Parses a stored DATETIME; Go's zero time maps back to the MySQL minimum
/// the shared code treats as zero.
pub fn parse_datetime(text: &str) -> Result<chrono::NaiveDateTime, PersistenceError> {
    let parsed = chrono::DateTime::parse_from_rfc3339(text)
        .map(|v| v.naive_utc())
        .or_else(|_| chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f"))
        .map_err(|e| internal(format!("invalid DATETIME {text}: {e}")))?;
    if parsed.and_utc().timestamp() == GO_ZERO_SECONDS
        && parsed.and_utc().timestamp_subsec_nanos() == 0
    {
        return Ok(
            chrono::DateTime::from_timestamp(MIN_MYSQL_DATETIME_SECONDS, 0)
                .expect("mysql min time")
                .naive_utc(),
        );
    }
    Ok(parsed)
}

pub fn to_sql(value: &Value) -> rusqlite::types::Value {
    match value {
        Value::I32(v) => rusqlite::types::Value::Integer(i64::from(*v)),
        Value::I64(v) => rusqlite::types::Value::Integer(*v),
        Value::Bytes(v) => rusqlite::types::Value::Blob(v.clone()),
        Value::Text(v) => rusqlite::types::Value::Text(v.clone()),
        Value::Timestamp(v) => rusqlite::types::Value::Text(format_datetime(v)),
    }
}

struct SqliteParam<'a>(&'a Value);

impl ToSql for SqliteParam<'_> {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self.0 {
            Value::I32(v) => i64::from(*v).into(),
            Value::I64(v) => (*v).into(),
            Value::Bytes(v) => ToSqlOutput::Borrowed(ValueRef::Blob(v)),
            Value::Text(v) => ToSqlOutput::Borrowed(ValueRef::Text(v.as_bytes())),
            Value::Timestamp(v) => format_datetime(v).into(),
        })
    }
}

fn read_column(cell: ValueRef<'_>, column: Column, i: usize) -> Result<Value, PersistenceError> {
    let bad = || PersistenceError::InternalDataInconsistency(format!("invalid SQL column {i}"));
    Ok(match (column, cell) {
        (Column::I32, ValueRef::Integer(v)) => Value::I32(i32::try_from(v).map_err(internal)?),
        (Column::I64, ValueRef::Integer(v)) => Value::I64(v),
        (Column::Bytes, ValueRef::Blob(v) | ValueRef::Text(v)) => Value::Bytes(v.to_vec()),
        (Column::Bytes, ValueRef::Null) => Value::Bytes(Vec::new()),
        // Nullable integer columns (e.g. visibility shard_id) read as zero,
        // like the MySQL reader's `Option<..>.unwrap_or(0)`.
        (Column::I32, ValueRef::Null) => Value::I32(0),
        (Column::I64, ValueRef::Null) => Value::I64(0),
        (Column::Text, ValueRef::Text(v) | ValueRef::Blob(v)) => {
            Value::Text(String::from_utf8(v.to_vec()).map_err(internal)?)
        }
        (Column::Timestamp, ValueRef::Text(v)) => {
            Value::Timestamp(parse_datetime(std::str::from_utf8(v).map_err(internal)?)?)
        }
        _ => return Err(bad()),
    })
}

struct SqliteTx<'a> {
    connection: &'a Connection,
}

impl SqlTx for SqliteTx<'_> {
    fn execute(&mut self, sql: &str, params: &[Value]) -> Result<u64, PersistenceError> {
        let sql = sqlite_statement(sql);
        let mut statement = self.connection.prepare_cached(&sql).map_err(sqlite_error)?;
        statement
            .execute(rusqlite::params_from_iter(params.iter().map(SqliteParam)))
            .map(|n| n as u64)
            .map_err(sqlite_error)
    }

    fn query(
        &mut self,
        sql: &str,
        params: &[Value],
        columns: &[Column],
    ) -> Result<Vec<Vec<Value>>, PersistenceError> {
        let sql = sqlite_statement(sql);
        let mut statement = self.connection.prepare_cached(&sql).map_err(sqlite_error)?;
        let mut rows = statement
            .query(rusqlite::params_from_iter(params.iter().map(SqliteParam)))
            .map_err(sqlite_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(sqlite_error)? {
            let mut values = Vec::with_capacity(columns.len());
            for (i, column) in columns.iter().enumerate() {
                values.push(read_column(
                    row.get_ref(i).map_err(sqlite_error)?,
                    *column,
                    i,
                )?);
            }
            out.push(values);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_sqlite_reads_preserve_executor_admission() {
        use std::{
            future::{poll_fn, Future},
            task::Poll,
        };

        let executor = Arc::new(SqliteReadExecutor::start().unwrap());
        let reader = executor.clone();
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let first = tokio::spawn(async move {
            reader
                .read(move || {
                    started.send(()).unwrap();
                    released.recv().map_err(internal)
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());

        let (run_cancelled, cancelled_ran) = std::sync::mpsc::channel();
        {
            let mut waiting = std::pin::pin!(executor.read(move || {
                run_cancelled.send(()).map_err(internal)
            }));
            poll_fn(|cx| {
                assert!(waiting.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }

        release.send(()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            executor.read(|| {
                assert_eq!(std::thread::current().name(), Some("history-sqlite-read"));
                Ok(())
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            cancelled_ran.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn rewrites_match_go_sqlite_overrides() {
        assert_eq!(
            sqlite_sql("SELECT range_id FROM shards WHERE shard_id = ? FOR UPDATE"),
            "SELECT range_id FROM shards WHERE shard_id = ?"
        );
        assert_eq!(
            sqlite_sql("SELECT range_id FROM shards WHERE shard_id=? LOCK IN SHARE MODE"),
            "SELECT range_id FROM shards WHERE shard_id=?"
        );
        assert!(
            sqlite_sql("INSERT IGNORE INTO signals_requested_sets (a) VALUES (?)")
                .starts_with("INSERT OR IGNORE INTO signals_requested_sets")
        );
        assert_eq!(
            sqlite_sql("DELETE FROM transfer_tasks WHERE shard_id=? AND task_id>=? AND task_id<? ORDER BY task_id LIMIT ?"),
            "DELETE FROM transfer_tasks WHERE rowid IN (SELECT rowid FROM transfer_tasks WHERE shard_id=? AND task_id>=? AND task_id<? ORDER BY task_id LIMIT ?)"
        );
        assert_eq!(
            sqlite_sql("DELETE FROM transfer_tasks WHERE shard_id=? AND task_id>=? AND task_id<?"),
            "DELETE FROM transfer_tasks WHERE shard_id=? AND task_id>=? AND task_id<?"
        );
    }

    #[test]
    fn datetime_round_trips_and_maps_zero_time() {
        let t = chrono::DateTime::from_timestamp(1_700_000_000, 123)
            .unwrap()
            .naive_utc();
        let text = format_datetime(&t);
        assert_eq!(text, "2023-11-14T22:13:20.000000123Z");
        assert_eq!(parse_datetime(&text).unwrap(), t);
        let min = chrono::DateTime::from_timestamp(MIN_MYSQL_DATETIME_SECONDS, 0)
            .unwrap()
            .naive_utc();
        assert_eq!(format_datetime(&min), "0001-01-01T00:00:00.000000000Z");
        assert_eq!(
            parse_datetime("0001-01-01T00:00:00.000000000Z").unwrap(),
            min
        );
    }

    #[test]
    fn cached_statement_rebinds_borrowed_text_and_blob() {
        let pool = SqlitePool::from_connection(Connection::open_in_memory().unwrap());
        pool.autocommit(|tx| {
            for (text, blob) in [("a\0β", vec![0, 255]), ("", Vec::new())] {
                let rows = tx.query(
                    "SELECT ?, ?, typeof(?), typeof(?)",
                    &[
                        Value::Text(text.into()),
                        Value::Bytes(blob.clone()),
                        Value::Text(text.into()),
                        Value::Bytes(blob.clone()),
                    ],
                    &[Column::Text, Column::Bytes, Column::Text, Column::Text],
                )?;
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0][0].as_text()?, text);
                assert_eq!(rows[0][1].as_bytes()?, blob);
                assert_eq!(rows[0][2].as_text()?, "text");
                assert_eq!(rows[0][3].as_text()?, "blob");
            }
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn transaction_and_autocommit_round_trip() {
        let pool = SqlitePool::from_connection(Connection::open_in_memory().unwrap());
        pool.autocommit(|tx| {
            tx.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB, ts DATETIME)",
                &[],
            )
        })
        .unwrap();
        let ts = chrono::DateTime::from_timestamp(5, 0).unwrap().naive_utc();
        pool.transaction(|tx| {
            tx.execute(
                "INSERT INTO t (id, b, ts) VALUES (?, ?, ?)",
                &[
                    Value::I64(1),
                    Value::Bytes(vec![1, 2]),
                    Value::Timestamp(ts),
                ],
            )
        })
        .unwrap();
        let err = pool
            .autocommit(|tx| tx.execute("INSERT INTO t (id) VALUES (?)", &[Value::I64(1)]))
            .unwrap_err();
        assert!(
            matches!(err, PersistenceError::ConditionFailed(_)),
            "{err:?}"
        );
        let rows = pool
            .autocommit(|tx| {
                tx.query(
                    "SELECT id, b, ts FROM t WHERE id = ? FOR UPDATE",
                    &[Value::I32(1)],
                    &[Column::I64, Column::Bytes, Column::Timestamp],
                )
            })
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1].as_bytes().unwrap(), &[1, 2]);
        assert_eq!(rows[0][2].nanos().unwrap(), 5_000_000_000);
    }
}
