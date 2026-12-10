//! Matching task-store adapter for Cadence's existing PostgreSQL schema.
//!
//! This adapter never creates or migrates schema. It supports PostgreSQL
//! transport settings accepted by Go's lib/pq and one or more configured
//! physical database shards.

use crate::{
    matching_blob::{self as blob, BlobEncoding, TaskListData},
    matching_sqlite::StorageError,
    matching_task_store::{
        AllocatedTask, BackendErrorKind, ListTaskListPage, MatchingTaskStore, OrphanTask, Result,
        TaskListKey, TaskListListItem, TaskListPageToken, TaskListRecord,
    },
};
use openssl::{
    pkey::PKey,
    ssl::{SslConnector, SslMethod, SslVerifyMode},
    x509::X509,
};
use postgres::{config::SslMode, types::ToSql, Client, Config, NoTls};
use postgres_openssl::MakeTlsConnector;
use std::{
    ops::{Deref, DerefMut},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

/// The synchronous postgres driver owns a Tokio runtime. Queries and client
/// destruction must run outside any caller runtime, including current-thread
/// runtimes where block_in_place is unavailable. Scoped threads preserve the
/// synchronous API and borrowed transaction inputs without changing SQL behavior.
pub(crate) fn outside_runtime<T: Send>(operation: impl FnOnce() -> T + Send) -> T {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        // Multi-thread runtimes: block_in_place exits the runtime context on
        // the current thread (hands its queue to another worker), so the
        // driver's nested block_on is allowed without spawning an OS thread
        // per call. Current-thread runtimes cannot block_in_place; keep the
        // scoped-thread fallback there.
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
            return tokio::task::block_in_place(operation);
        }
        std::thread::scope(|scope| match scope.spawn(operation).join() {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        })
    } else {
        operation()
    }
}

const DEFAULT_MAX_IDLE_CONNS: usize = 2;

/// One PostgreSQL endpoint from Go's `MultipleDatabasesConfig` list.
#[derive(Debug, Clone)]
pub struct PostgresShardConfig {
    /// Go's `ConnectAddr` in host:port form.
    pub connect_addr: String,
    pub user: String,
    pub password: String,
    /// Empty database names are rejected by Go's task plugin.
    pub database_name: String,
    /// Go `ConnectAttributes`; accepted settings include sslmode/cert files,
    /// connect_timeout (seconds), application_name, and options.
    pub connect_attributes: std::collections::HashMap<String, String>,
    /// Go PostgreSQL TLS settings; explicit connect attributes override these.
    pub tls: Option<PostgresTlsConfig>,
}

#[derive(Debug, Clone, Default)]
pub struct PostgresTlsConfig {
    pub enabled: bool,
    pub ssl_mode: String,
    pub ca_file: String,
    pub cert_file: String,
    pub key_file: String,
}

/// PostgreSQL Matching task-store settings shared by each database shard.
#[derive(Debug, Clone)]
pub struct PostgresTaskStoreConfig {
    /// One endpoint for the singleton SQL driver or exactly `n_shards`
    /// endpoints for Go's multiple-databases driver.
    pub shards: Vec<PostgresShardConfig>,
    /// Go `NumShards`, used for the task-list row hash even with one DB.
    pub n_shards: usize,
    /// Go `UseMultipleDatabases` controls physical database routing. When
    /// false, every logical shard shares `shards[0]` but retains its row key.
    pub use_multiple_databases: bool,
    /// Go `maxConns`: nonpositive means unlimited.
    pub max_conns: i64,
    /// Go only sets a positive max-idle value; otherwise database/sql defaults
    /// to two idle connections.
    pub max_idle_conns: i64,
    /// Go expires connections when returned to the pool, never during use.
    pub max_conn_lifetime: Option<Duration>,
    pub encoding: BlobEncoding,
}

pub(crate) type HistoryStatements = Vec<(&'static str, postgres::Statement)>;

struct IdleConnection {
    client: Client,
    history_statements: HistoryStatements,
    created_at: Instant,
}

#[derive(Default)]
struct PoolState {
    idle: Vec<IdleConnection>,
    open: usize,
}

pub(crate) struct PostgresConnectionPool {
    options: Config,
    tls: Option<PostgresTlsConnectorConfig>,
    max_open: usize,
    max_idle: usize,
    max_lifetime: Option<Duration>,
    state: Mutex<PoolState>,
    available: Condvar,
}

impl Drop for PostgresConnectionPool {
    fn drop(&mut self) {
        let idle = std::mem::take(
            &mut self
                .state
                .get_mut()
                .expect("PostgreSQL Matching pool lock")
                .idle,
        );
        outside_runtime(move || drop(idle));
    }
}

#[derive(Clone)]
struct PostgresTlsConnectorConfig {
    verify_peer: bool,
    verify_hostname: bool,
    ssl_inline: bool,
    root_cert: Option<String>,
    cert: Option<String>,
    key: Option<String>,
}

impl PostgresConnectionPool {
    fn new(
        options: Config,
        tls: Option<PostgresTlsConnectorConfig>,
        max_open: usize,
        max_idle: usize,
        max_lifetime: Option<Duration>,
    ) -> Arc<Self> {
        Arc::new(Self {
            options,
            tls,
            max_open,
            max_idle,
            max_lifetime,
            state: Mutex::new(PoolState::default()),
            available: Condvar::new(),
        })
    }

    pub(crate) fn checkout(self: &Arc<Self>) -> Result<PostgresLease> {
        outside_runtime(|| self.checkout_until(None))
    }

    pub(crate) fn checkout_with_timeout(
        self: &Arc<Self>,
        timeout: Duration,
    ) -> Result<PostgresLease> {
        outside_runtime(|| self.checkout_until(Some(Instant::now() + timeout)))
    }

    fn checkout_until(self: &Arc<Self>, deadline: Option<Instant>) -> Result<PostgresLease> {
        'checkout: loop {
            let mut state = self.state.lock().expect("PostgreSQL Matching pool lock");
            if let Some(idle) = state.idle.pop() {
                let expired = self
                    .max_lifetime
                    .is_some_and(|lifetime| idle.created_at.elapsed() >= lifetime);
                if expired || idle.client.is_closed() {
                    state.open -= 1;
                    self.available.notify_one();
                    drop(state);
                    drop(idle);
                    continue 'checkout;
                }
                return Ok(PostgresLease {
                    pool: self.clone(),
                    client: Some(idle.client),
                    history_statements: idle.history_statements,
                    created_at: idle.created_at,
                    discard: false,
                });
            }
            if state.open < self.max_open {
                state.open += 1;
                drop(state);
                let connected: Result<Client> = match &self.tls {
                    Some(tls) => match postgres_tls_connector(tls) {
                        Ok(connector) => self
                            .options
                            .connect(connector)
                            .map_err(normalize_postgres_error),
                        Err(error) => Err(error),
                    },
                    None => self
                        .options
                        .connect(NoTls)
                        .map_err(normalize_postgres_error),
                };
                return match connected {
                    Ok(client) => Ok(PostgresLease {
                        pool: self.clone(),
                        client: Some(client),
                        history_statements: Vec::new(),
                        created_at: Instant::now(),
                        discard: false,
                    }),
                    Err(error) => {
                        let mut state = self.state.lock().expect("PostgreSQL Matching pool lock");
                        state.open -= 1;
                        self.available.notify_one();
                        Err(error)
                    }
                };
            }
            state = if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(StorageError::Backend {
                        kind: BackendErrorKind::Timeout,
                        message: "PostgreSQL connection pool checkout timed out".into(),
                    });
                }
                let (state, timeout) = self
                    .available
                    .wait_timeout(state, remaining)
                    .expect("PostgreSQL Matching pool lock");
                if timeout.timed_out() && state.open >= self.max_open && state.idle.is_empty() {
                    return Err(StorageError::Backend {
                        kind: BackendErrorKind::Timeout,
                        message: "PostgreSQL connection pool checkout timed out".into(),
                    });
                }
                state
            } else {
                self.available
                    .wait(state)
                    .expect("PostgreSQL Matching pool lock")
            };
            drop(state);
        }
    }
}

pub(crate) struct PostgresLease {
    pool: Arc<PostgresConnectionPool>,
    client: Option<Client>,
    history_statements: HistoryStatements,
    created_at: Instant,
    discard: bool,
}

impl PostgresLease {
    pub(crate) fn history_connection(
        &mut self,
    ) -> (&mut Client, &mut HistoryStatements) {
        (
            self.client.as_mut().expect("PostgreSQL lease is active"),
            &mut self.history_statements,
        )
    }

    fn poison_if_closed(&mut self, error: &postgres::Error) {
        self.discard |= error.is_closed();
    }
}

impl Deref for PostgresLease {
    type Target = Client;
    fn deref(&self) -> &Self::Target {
        self.client.as_ref().expect("PostgreSQL lease is active")
    }
}

impl DerefMut for PostgresLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client.as_mut().expect("PostgreSQL lease is active")
    }
}

impl Drop for PostgresLease {
    fn drop(&mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        let mut state = self
            .pool
            .state
            .lock()
            .expect("PostgreSQL Matching pool lock");
        let expired = self
            .pool
            .max_lifetime
            .is_some_and(|lifetime| self.created_at.elapsed() >= lifetime);
        if !self.discard && !client.is_closed() && !expired && state.idle.len() < self.pool.max_idle
        {
            state.idle.push(IdleConnection {
                client,
                history_statements: std::mem::take(&mut self.history_statements),
                created_at: self.created_at,
            });
            drop(state);
            // Go database/sql wakes a queued request when a healthy connection
            // returns, as well as when discarding one opens a new slot.
            self.pool.available.notify_one();
        } else {
            state.open -= 1;
            drop(state);
            outside_runtime(move || drop(client));
            self.pool.available.notify_one();
        }
    }
}

/// PostgreSQL store over Go's existing cadence task tables.
pub struct PostgresTaskStore {
    pools: Vec<Arc<PostgresConnectionPool>>,
    n_shards: usize,
    use_multiple_databases: bool,
    encoding: BlobEncoding,
    encoding_source: Option<crate::matching_blob::EncodingSource>,
}

// Statements mirror go/common/persistence/sql/sqlplugin/postgres/task.go
// (consts at lines 32-104); `matching_postgres_sql_matches_go_task_go` pins them.
const SELECT_TASK_LIST: &str = "SELECT domain_id, range_id, name, task_type, data, data_encoding FROM task_lists WHERE shard_id = $1 AND domain_id = $2 AND name = $3 AND task_type = $4";
const LOCK_TASK_LIST: &str = "SELECT range_id FROM task_lists WHERE shard_id = $1 AND domain_id = $2 AND name = $3 AND task_type = $4 FOR UPDATE";
const INSERT_TASK_LIST: &str = "INSERT INTO task_lists(shard_id, domain_id, name, task_type, range_id, data, data_encoding) VALUES ($1, $2, $3, $4, $5, $6, $7)";
const UPDATE_TASK_LIST: &str = "UPDATE task_lists SET range_id = $1, data = $2, data_encoding = $3 WHERE shard_id = $4 AND domain_id = $5 AND name = $6 AND task_type = $7";
const DELETE_TASK_LIST: &str = "DELETE FROM task_lists WHERE shard_id=$1 AND domain_id=$2 AND name=$3 AND task_type=$4 AND range_id=$5";
const INSERT_TASK: &str = "INSERT INTO tasks(domain_id, task_list_name, task_type, task_id, data, data_encoding) VALUES($1, $2, $3, $4, $5, $6)";
const SELECT_TASKS: &str = "SELECT task_id, data, data_encoding FROM tasks WHERE domain_id = $1 AND task_list_name = $2 AND task_type = $3 AND task_id > $4 AND task_id <= $5 ORDER BY task_id LIMIT $6";
const COUNT_TASKS: &str = "SELECT count(1) as count FROM tasks WHERE domain_id = $1 AND task_list_name = $2 AND task_type = $3 AND task_id > $4";
const DELETE_TASK: &str =
    "DELETE FROM tasks WHERE domain_id = $1 AND task_list_name = $2 AND task_type = $3 AND task_id = $4";
const RANGE_DELETE_TASKS: &str = "DELETE FROM tasks WHERE domain_id = $1 AND task_list_name = $2 AND task_type = $3 AND task_id IN (SELECT task_id FROM tasks WHERE domain_id = $1 AND task_list_name = $2 AND task_type = $3 AND task_id <= $4 ORDER BY domain_id,task_list_name,task_type,task_id LIMIT $5 )";

impl PostgresTaskStore {
    pub(crate) fn history_pool(&self) -> Arc<PostgresConnectionPool> {
        self.pools[0].clone()
    }
    /// Encode new rows with Go's dynamic `history.serializationEncoding`
    /// instead of the (Go-ignored) SQL `encodingType` setting.
    pub fn with_encoding_source(mut self, source: crate::matching_blob::EncodingSource) -> Self {
        self.encoding_source = Some(source);
        self
    }

    fn write_encoding(&self) -> Result<BlobEncoding> {
        match &self.encoding_source {
            Some(source) => Ok(source.current()?),
            None => Ok(self.encoding),
        }
    }

    pub fn connect(config: PostgresTaskStoreConfig) -> Result<Self> {
        Self::connect_inner(config, true)
    }

    /// Connect to a visibility database without requiring task tables.
    pub fn connect_visibility_only(config: PostgresTaskStoreConfig) -> Result<Self> {
        Self::connect_inner(config, false)
    }

    fn connect_inner(config: PostgresTaskStoreConfig, validate_tasks: bool) -> Result<Self> {
        validate_shard_config(&config)?;
        if config.n_shards > u32::MAX as usize {
            return Err(configuration_error(
                "n_shards exceeds FarmHash routing range".into(),
            ));
        }
        let max_open = if config.max_conns <= 0 {
            usize::MAX
        } else {
            usize::try_from(config.max_conns).unwrap_or(usize::MAX)
        };
        let configured_idle = if config.max_idle_conns > 0 {
            usize::try_from(config.max_idle_conns).unwrap_or(usize::MAX)
        } else {
            DEFAULT_MAX_IDLE_CONNS
        };
        let max_idle = configured_idle.min(max_open);
        let max_lifetime = config.max_conn_lifetime.filter(|value| !value.is_zero());
        let mut pools = Vec::with_capacity(config.shards.len());
        for shard in config.shards {
            let (options, tls) = postgres_options(&shard)?;
            let pool = PostgresConnectionPool::new(options, tls, max_open, max_idle, max_lifetime);
            let mut client = pool.checkout()?;
            if validate_tasks {
                validate_postgres_schema(&mut client)?;
            }
            outside_runtime(move || drop(client));
            pools.push(pool);
        }
        Ok(Self {
            pools,
            n_shards: config.n_shards,
            use_multiple_databases: config.use_multiple_databases,
            encoding: config.encoding,
            encoding_source: None,
        })
    }

    /// Build the task store and domain reader over the same configured pool.
    /// Domain cache reads therefore consume the same Go-compatible maxConns.
    pub fn connect_with_domain_metadata(
        config: PostgresTaskStoreConfig,
        active_cluster_name: impl Into<String>,
    ) -> Result<(
        Self,
        crate::matching_domain_postgres::PostgresDomainMetadataStore,
    )> {
        let store = Self::connect(config)?;
        let pool = store.pools[0].clone();
        let metadata =
            crate::matching_domain_postgres::PostgresDomainMetadataStore::from_shared_pool(
                pool,
                active_cluster_name,
            );
        Ok((store, metadata))
    }

    fn pool(&self, key: &TaskListKey) -> &Arc<PostgresConnectionPool> {
        &self.pools[database_index(self.shard_id(key) as usize, self.use_multiple_databases)]
    }

    fn shard_id(&self, key: &TaskListKey) -> i32 {
        crate::matching_task_store::go_db_shard_id(&key.domain_id, &key.name, self.n_shards)
    }

    fn read_task_list_row(
        &self,
        client: &mut PostgresLease,
        key: &TaskListKey,
    ) -> Result<Option<(i64, Vec<u8>, String)>> {
        let shard_id = self.shard_id(key);
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &shard_id,
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
        ];
        match client.query_opt(SELECT_TASK_LIST, params) {
            Ok(row) => row
                .map(|row| {
                    // Columns: domain_id, range_id, name, task_type, data, data_encoding.
                    Ok((
                        row.try_get(1).map_err(normalize_postgres_error)?,
                        row.try_get(4).map_err(normalize_postgres_error)?,
                        row.try_get(5).map_err(normalize_postgres_error)?,
                    ))
                })
                .transpose(),
            Err(error) => {
                client.poison_if_closed(&error);
                Err(normalize_postgres_error(error))
            }
        }
    }

    fn decode_task_list_row(row: (i64, Vec<u8>, String)) -> Result<TaskListRecord> {
        let (range_id, bytes, encoding) = row;
        let encoding = BlobEncoding::parse(&encoding)?;
        let blob = encoding.decode(&bytes)?;
        Ok(TaskListRecord {
            range_id,
            data: blob::decode_task_list(&blob)?,
        })
    }

    fn encode_task_list(&self, data: &TaskListData) -> Result<(Vec<u8>, &'static str)> {
        let bytes = blob::encode_task_list(data);
        let encoding = self.write_encoding()?;
        Ok((encoding.encode(&bytes)?, encoding.as_str()))
    }

    fn lock_and_check(
        &self,
        transaction: &mut postgres::Transaction<'_>,
        key: &TaskListKey,
        expected_range: i64,
    ) -> Result<()> {
        let shard_id = self.shard_id(key);
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &shard_id,
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
        ];
        let actual: Option<i64> = transaction
            .query_opt(LOCK_TASK_LIST, params)
            .map_err(normalize_postgres_error)?
            .map(|row| row.get(0));
        let Some(actual) = actual else {
            return Err(StorageError::ConditionFailed(
                "Task list does not exist.".into(),
            ));
        };
        if actual != expected_range {
            return Err(StorageError::ConditionFailed(format!(
                "Task list range ID was {actual} when it was should have been {expected_range}"
            )));
        }
        Ok(())
    }
}

// Go sql/sqlplugin/postgres/task.go listTaskListQry / getOrphanTaskQry.
const LIST_TASK_LISTS: &str = "SELECT domain_id, range_id, name, task_type, data, data_encoding FROM task_lists WHERE shard_id = $1 AND ((domain_id = $2 AND name = $3 AND task_type > $4) OR (domain_id=$5 AND name > $6) OR (domain_id > $7)) ORDER BY domain_id,name,task_type LIMIT $8";
const GET_ORPHAN_TASKS: &str = "SELECT task_id, domain_id, task_list_name, task_type FROM tasks AS t WHERE NOT EXISTS ( SELECT domain_id, name, task_type FROM task_lists AS tl WHERE t.domain_id=tl.domain_id and t.task_list_name=tl.name and t.task_type=tl.task_type ) LIMIT $1;";

impl MatchingTaskStore for PostgresTaskStore {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<crate::config_store::ConfigStoreRow>, String> {
        // Go sqlplugin/postgres SelectLatestConfig on the default shard.
        // The sync postgres driver owns a runtime: run off any caller runtime.
        outside_runtime(|| {
            let mut lease = self.pools[0].checkout().map_err(|e| e.to_string())?;
            let row = lease
                .query_opt(
                    "SELECT version, data, data_encoding FROM cluster_config WHERE row_type = $1 ORDER BY version LIMIT 1;",
                    &[&row_type],
                )
                .map_err(|e| e.to_string())?;
            match row {
                None => Ok(None),
                Some(row) => Ok(Some(crate::config_store::ConfigStoreRow {
                    version: -row.try_get::<_, i64>(0).map_err(|e| e.to_string())?,
                    data: row.try_get(1).map_err(|e| e.to_string())?,
                    encoding: row.try_get(2).map_err(|e| e.to_string())?,
                })),
            }
        })
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &crate::config_store::ConfigStoreRow,
    ) -> std::result::Result<(), crate::config_store::ConfigWriteError> {
        use crate::config_store::ConfigWriteError;
        // Go sqlplugin/postgres InsertConfig on the default shard (negated version).
        outside_runtime(|| {
            let mut lease = self.pools[0]
                .checkout()
                .map_err(|e| ConfigWriteError::Other(e.to_string()))?;
            let version = -row.version;
            match lease.execute(
                "INSERT INTO cluster_config (row_type, version, timestamp, data, data_encoding) VALUES ($1, $2, now(), $3, $4)",
                &[&row_type, &version, &row.data, &row.encoding],
            ) {
                Ok(_) => Ok(()),
                Err(e) if e.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) => {
                    Err(ConfigWriteError::ConditionFailed(format!(
                        "Version {} already exists. Condition Failed",
                        row.version
                    )))
                }
                Err(e) => Err(ConfigWriteError::Other(e.to_string())),
            }
        })
    }

    fn get_task_list(&self, key: &TaskListKey) -> Result<TaskListRecord> {
        let mut client = self.pool(key).checkout()?;
        self.read_task_list_row(&mut client, key)?
            .ok_or(StorageError::NotFound)
            .and_then(Self::decode_task_list_row)
    }

    fn lease(
        &self,
        key: &TaskListKey,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> Result<TaskListRecord> {
        let shard_id = self.shard_id(key);
        let task_type = postgres_task_type(key)?;
        let mut client = self.pool(key).checkout()?;
        let mut current = match self.read_task_list_row(&mut client, key)? {
            Some((range_id, bytes, encoding)) => {
                if previous_range > 0 && previous_range != range_id {
                    return Err(stale_range(key, range_id));
                }
                Self::decode_task_list_row((range_id, bytes, encoding))?
            }
            None => {
                let data = TaskListData {
                    kind,
                    last_updated_nanos: now_nanos,
                    ..Default::default()
                };
                let (bytes, encoding) = self.encode_task_list(&data)?;
                let params: &[&(dyn ToSql + Sync)] = &[
                    &shard_id,
                    &key.domain_id.as_bytes().as_slice(),
                    &key.name,
                    &task_type,
                    &0_i64,
                    &bytes,
                    &encoding,
                ];
                client.execute(INSERT_TASK_LIST, params).map_err(|error| {
                    client.poison_if_closed(&error);
                    normalize_postgres_error(error)
                })?;
                TaskListRecord { range_id: 0, data }
            }
        };
        if previous_range > 0 && previous_range != current.range_id {
            return Err(stale_range(key, current.range_id));
        }
        let mut transaction = client.transaction().map_err(normalize_postgres_error)?;
        self.lock_and_check(&mut transaction, key, current.range_id)?;
        current.range_id = current.range_id.wrapping_add(1);
        current.data.last_updated_nanos = now_nanos;
        let (bytes, encoding) = self.encode_task_list(&current.data)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &current.range_id,
            &bytes,
            &encoding,
            &shard_id,
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
        ];
        let affected = transaction
            .execute(UPDATE_TASK_LIST, params)
            .map_err(normalize_postgres_error)?;
        if affected != 1 {
            return Err(StorageError::Backend {
                kind: BackendErrorKind::Permanent,
                message: format!("lease update affected {affected} rows instead of 1"),
            });
        }
        transaction.commit().map_err(normalize_postgres_error)?;
        current.data.kind = kind;
        Ok(current)
    }

    fn update_task_list(
        &self,
        key: &TaskListKey,
        range: i64,
        mut data: TaskListData,
        now_nanos: i64,
    ) -> Result<()> {
        data.last_updated_nanos = now_nanos;
        data.expiry_nanos = if matches!(data.kind, 1 | 2) {
            now_nanos.wrapping_add(86_400_000_000_000)
        } else {
            0
        };
        let shard_id = self.shard_id(key);
        let task_type = postgres_task_type(key)?;
        let mut client = self.pool(key).checkout()?;
        let mut transaction = client.transaction().map_err(normalize_postgres_error)?;
        self.lock_and_check(&mut transaction, key, range)?;
        let (bytes, encoding) = self.encode_task_list(&data)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &range,
            &bytes,
            &encoding,
            &shard_id,
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
        ];
        let affected = transaction
            .execute(UPDATE_TASK_LIST, params)
            .map_err(normalize_postgres_error)?;
        if affected != 1 {
            return Err(StorageError::Backend {
                kind: BackendErrorKind::Permanent,
                message: format!("task-list update affected {affected} rows instead of 1"),
            });
        }
        transaction.commit().map_err(normalize_postgres_error)
    }

    fn create_tasks_with_domains(
        &self,
        key: &TaskListKey,
        range: i64,
        now_nanos: i64,
        tasks: &[(Uuid, &AllocatedTask)],
    ) -> Result<()> {
        let task_type = postgres_task_type(key)?;
        let mut client = self.pool(key).checkout()?;
        let mut transaction = client.transaction().map_err(normalize_postgres_error)?;
        let write_encoding = self.write_encoding()?;
        for (domain, task) in tasks {
            let mut data = task
                .data
                .for_sql()
                .map_err(StorageError::MalformedSqlMatchingRunId)?;
            data.created_nanos = now_nanos;
            let bytes = write_encoding
                .encode(&blob::encode_task(&data).map_err(StorageError::BackendConfiguration)?)?;
            let encoding = write_encoding.as_str();
            let params: &[&(dyn ToSql + Sync)] = &[
                &domain.as_bytes().as_slice(),
                &key.name,
                &task_type,
                &task.task_id,
                &bytes,
                &encoding,
            ];
            transaction
                .execute(INSERT_TASK, params)
                .map_err(normalize_postgres_error)?;
        }
        self.lock_and_check(&mut transaction, key, range)?;
        transaction.commit().map_err(normalize_postgres_error)
    }

    fn get_tasks(
        &self,
        key: &TaskListKey,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> Result<Vec<AllocatedTask>> {
        let mut client = self.pool(key).checkout()?;
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
            &read_level,
            &max_read_level,
            &batch_size,
        ];
        let rows = client.query(SELECT_TASKS, params).map_err(|error| {
            client.poison_if_closed(&error);
            normalize_postgres_error(error)
        })?;
        rows.into_iter()
            .map(|row| {
                let task_id: i64 = row.try_get(0).map_err(normalize_postgres_error)?;
                let bytes: Vec<u8> = row.try_get(1).map_err(normalize_postgres_error)?;
                let label: String = row.try_get(2).map_err(normalize_postgres_error)?;
                let encoding = BlobEncoding::parse(&label)?;
                Ok(AllocatedTask {
                    task_id,
                    data: blob::decode_task(&encoding.decode(&bytes)?)?,
                })
            })
            .collect()
    }

    fn task_list_size(&self, key: &TaskListKey, ack_level: i64) -> Result<i64> {
        let mut client = self.pool(key).checkout()?;
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
            &ack_level,
        ];
        client
            .query_one(COUNT_TASKS, params)
            .and_then(|row| row.try_get(0))
            .map_err(|error| {
                client.poison_if_closed(&error);
                normalize_postgres_error(error)
            })
    }

    fn complete_task(&self, key: &TaskListKey, task_id: i64) -> Result<()> {
        let mut client = self.pool(key).checkout()?;
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
            &task_id,
        ];
        client
            .execute(DELETE_TASK, params)
            .map(|_| ())
            .map_err(|error| {
                client.poison_if_closed(&error);
                normalize_postgres_error(error)
            })
    }

    fn complete_tasks_less_than(
        &self,
        key: &TaskListKey,
        inclusive_task_id: i64,
        limit: i64,
    ) -> Result<usize> {
        if limit == 0 {
            return Err(StorageError::MissingLimit);
        }
        let mut client = self.pool(key).checkout()?;
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
            &inclusive_task_id,
            &limit,
        ];
        let affected = client
            .execute(RANGE_DELETE_TASKS, params)
            .map_err(|error| {
                client.poison_if_closed(&error);
                normalize_postgres_error(error)
            })?;
        usize::try_from(affected).map_err(|error| StorageError::Backend {
            kind: BackendErrorKind::Permanent,
            message: format!("PostgreSQL affected-row count did not fit usize: {error}"),
        })
    }

    fn delete_task_list(&self, key: &TaskListKey, range: i64) -> Result<()> {
        let shard_id = self.shard_id(key);
        let mut client = self.pool(key).checkout()?;
        let task_type = postgres_task_type(key)?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &shard_id,
            &key.domain_id.as_bytes().as_slice(),
            &key.name,
            &task_type,
            &range,
        ];
        let affected = client.execute(DELETE_TASK_LIST, params).map_err(|error| {
            client.poison_if_closed(&error);
            normalize_postgres_error(error)
        })?;
        if affected != 1 {
            return Err(StorageError::DeleteCount(affected as usize));
        }
        Ok(())
    }

    fn list_task_list(
        &self,
        page_size: usize,
        token: Option<&TaskListPageToken>,
    ) -> Result<ListTaskListPage> {
        let mut token = token.cloned().unwrap_or_default();
        loop {
            let shard = token.shard_id;
            let pool = &self.pools[database_index(shard as usize, self.use_multiple_databases)];
            let tt = i16::try_from(token.task_type).unwrap_or(i16::MIN);
            let dom = token.domain_id.as_bytes().as_slice();
            let limit = page_size as i64;
            let params: &[&(dyn ToSql + Sync)] = &[
                &shard,
                &dom,
                &token.name,
                &tt,
                &dom,
                &token.name,
                &dom,
                &limit,
            ];
            let mut client = pool.checkout()?;
            let rows = client.query(LIST_TASK_LISTS, params).map_err(|e| {
                client.poison_if_closed(&e);
                normalize_postgres_error(e)
            })?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let d: Vec<u8> = r.try_get(0).map_err(normalize_postgres_error)?;
                let tt: i16 = r.try_get(3).map_err(normalize_postgres_error)?;
                out.push((
                    d,
                    r.try_get::<_, i64>(1).map_err(normalize_postgres_error)?,
                    r.try_get::<_, String>(2)
                        .map_err(normalize_postgres_error)?,
                    tt as i32,
                    r.try_get::<_, Vec<u8>>(4)
                        .map_err(normalize_postgres_error)?,
                    r.try_get::<_, String>(5)
                        .map_err(normalize_postgres_error)?,
                ));
            }
            if out.is_empty() {
                if (shard as usize) + 1 < self.n_shards {
                    token = TaskListPageToken {
                        shard_id: shard + 1,
                        ..Default::default()
                    };
                    continue;
                }
                return Ok(ListTaskListPage::default());
            }
            let mut items = Vec::with_capacity(out.len());
            for (d, range_id, name, task_type, data, encoding) in out {
                let domain_id = Uuid::from_slice(&d).map_err(|e| StorageError::Backend {
                    kind: BackendErrorKind::Internal,
                    message: e.to_string(),
                })?;
                let rec = Self::decode_task_list_row((range_id, data, encoding))?;
                items.push(TaskListListItem {
                    key: TaskListKey {
                        domain_id,
                        name,
                        task_type,
                    },
                    range_id,
                    data: rec.data,
                });
            }
            let next = if items.len() >= page_size {
                let last = items.last().expect("non-empty");
                Some(TaskListPageToken {
                    shard_id: shard,
                    domain_id: last.key.domain_id,
                    name: last.key.name.clone(),
                    task_type: last.key.task_type,
                })
            } else if (shard as usize) + 1 < self.n_shards {
                Some(TaskListPageToken {
                    shard_id: shard + 1,
                    ..Default::default()
                })
            } else {
                None
            };
            return Ok(ListTaskListPage { items, next });
        }
    }

    fn get_orphan_tasks(&self, limit: i64) -> Result<Vec<OrphanTask>> {
        if limit == 0 {
            return Err(StorageError::MissingLimit);
        }
        if self.pools.len() > 1 {
            return Err(StorageError::Backend {
                kind: BackendErrorKind::Internal,
                message:
                    "invalid dbShardID -1 shouldn't be used to SelectContext, there must be a bug"
                        .into(),
            });
        }
        let mut client = self.pools[0].checkout()?;
        let rows = client.query(GET_ORPHAN_TASKS, &[&limit]).map_err(|e| {
            client.poison_if_closed(&e);
            normalize_postgres_error(e)
        })?;
        let mut raw = Vec::with_capacity(rows.len());
        for r in rows {
            let tt: i16 = r.try_get(3).map_err(normalize_postgres_error)?;
            raw.push((
                r.try_get::<_, i64>(0).map_err(normalize_postgres_error)?,
                r.try_get::<_, Vec<u8>>(1)
                    .map_err(normalize_postgres_error)?,
                r.try_get::<_, String>(2)
                    .map_err(normalize_postgres_error)?,
                tt as i32,
            ));
        }
        raw.into_iter()
            .map(|(task_id, d, name, task_type)| {
                let domain_id = Uuid::from_slice(&d).map_err(|e| StorageError::Backend {
                    kind: BackendErrorKind::Internal,
                    message: e.to_string(),
                })?;
                Ok(OrphanTask {
                    key: TaskListKey {
                        domain_id,
                        name,
                        task_type,
                    },
                    task_id,
                })
            })
            .collect()
    }
}

#[path = "matching_postgres_native.rs"]
mod native;

impl std::fmt::Debug for PostgresTaskStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PostgresTaskStore")
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl crate::SemaphorePersistence for PostgresTaskStore {
    async fn create_semaphore(
        &self,
        domain: &str,
        name: &str,
        size: i32,
        bucket_size: i32,
    ) -> std::result::Result<crate::SemaphoreMetadata, crate::SemaphoreError> {
        crate::SqlUnsupportedSemaphorePersistence
            .create_semaphore(domain, name, size, bucket_size)
            .await
    }

    async fn get_semaphore_metadata(
        &self,
        domain_id: &str,
        name: &str,
    ) -> std::result::Result<crate::SemaphoreMetadata, crate::AcquireError> {
        crate::SqlUnsupportedSemaphorePersistence
            .get_semaphore_metadata(domain_id, name)
            .await
    }

    async fn scan_semaphore_bucket(
        &self,
        domain_id: &str,
        name: &str,
        bucket: i32,
        page_size: usize,
        next_page_token: Option<&[u8]>,
    ) -> std::result::Result<crate::SemaphoreBucketPage, crate::AcquireError> {
        crate::SqlUnsupportedSemaphorePersistence
            .scan_semaphore_bucket(domain_id, name, bucket, page_size, next_page_token)
            .await
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        domain_id: &str,
        name: &str,
        bucket: i32,
        token_id: i32,
    ) -> std::result::Result<String, crate::AcquireError> {
        crate::SqlUnsupportedSemaphorePersistence
            .get_semaphore_ownership_by_token(domain_id, name, bucket, token_id)
            .await
    }

    async fn grant_semaphore_token(
        &self,
        domain_id: &str,
        name: &str,
        bucket: i32,
        token_id: i32,
        owner_id: &str,
    ) -> std::result::Result<crate::GrantOutcome, crate::AcquireError> {
        crate::SqlUnsupportedSemaphorePersistence
            .grant_semaphore_token(domain_id, name, bucket, token_id, owner_id)
            .await
    }
}

fn postgres_options(
    shard: &PostgresShardConfig,
) -> Result<(Config, Option<PostgresTlsConnectorConfig>)> {
    if shard.database_name.is_empty() {
        return Err(configuration_error(
            "PostgreSQL database_name must not be empty".into(),
        ));
    }
    let (host, port) = split_host_port(&shard.connect_addr)?;
    let mut options = Config::new();
    options
        .host(&host)
        .port(port)
        .user(&shard.user)
        .password(&shard.password)
        .dbname(&shard.database_name);
    let mut ssl_mode = shard
        .tls
        .as_ref()
        .filter(|tls| tls.enabled)
        .map(|tls| {
            if tls.ssl_mode.is_empty() {
                "require".to_owned()
            } else {
                tls.ssl_mode.clone()
            }
        })
        .unwrap_or_else(|| "disable".to_owned());
    let active_tls = shard.tls.as_ref().filter(|tls| tls.enabled);
    let mut root_cert = active_tls
        .map(|tls| tls.ca_file.clone())
        .unwrap_or_default();
    let mut cert = active_tls
        .map(|tls| tls.cert_file.clone())
        .unwrap_or_default();
    let mut key_file = active_tls
        .map(|tls| tls.key_file.clone())
        .unwrap_or_default();
    let mut ssl_inline = false;
    for (key, value) in &shard.connect_attributes {
        match key.to_ascii_lowercase().as_str() {
            "sslmode" => ssl_mode = value.clone(),
            "sslrootcert" => root_cert = value.clone(),
            "sslcert" => cert = value.clone(),
            "sslkey" => key_file = value.clone(),
            "sslinline" => ssl_inline = value == "true",
            "connect_timeout" => {
                let seconds = value.parse::<u64>().map_err(|_| {
                    configuration_error(format!(
                        "invalid PostgreSQL connect_timeout {value:?}; expected whole seconds"
                    ))
                })?;
                if seconds > 0 {
                    options.connect_timeout(Duration::from_secs(seconds));
                }
            }
            "application_name" => {
                options.application_name(value);
            }
            "options" => {
                options.options(value);
            }
            other => {
                return Err(configuration_error(format!(
                    "unsupported PostgreSQL connect attribute {other:?}"
                )))
            }
        }
    }
    // lib/pq treats an explicitly empty sslmode like its default mode,
    // require. ConnectAttributes are applied after the TLS block in Go.
    if ssl_mode.is_empty() {
        ssl_mode = "require".to_owned();
    }
    let root_cert_exists = !root_cert.is_empty() && std::path::Path::new(&root_cert).exists();
    let (mode, verify_peer, verify_hostname) = match ssl_mode.as_str() {
        "disable" => (SslMode::Disable, false, false),
        // lib/pq v1.10.2 treats require like verify-ca when sslrootcert
        // exists, and ignores a missing sslrootcert.
        "require" => (SslMode::Require, root_cert_exists, false),
        "verify-ca" => (SslMode::Require, true, false),
        "verify-full" => (SslMode::Require, true, true),
        other => {
            return Err(configuration_error(format!(
                "unsupported PostgreSQL sslmode {other:?}"
            )))
        }
    };
    options.ssl_mode(mode);
    let tls = if ssl_mode == "disable" {
        None
    } else {
        if cert.is_empty() != key_file.is_empty() {
            return Err(configuration_error(
                "PostgreSQL sslcert and sslkey must be configured together".into(),
            ));
        }
        Some(PostgresTlsConnectorConfig {
            verify_peer,
            verify_hostname,
            ssl_inline,
            root_cert: (root_cert_exists || verify_peer)
                .then_some(root_cert)
                .filter(|path| !path.is_empty()),
            cert: (!cert.is_empty()).then_some(cert),
            key: (!key_file.is_empty()).then_some(key_file),
        })
    };
    Ok((options, tls))
}

fn postgres_tls_connector(config: &PostgresTlsConnectorConfig) -> Result<MakeTlsConnector> {
    let mut builder = SslConnector::builder(SslMethod::tls()).map_err(|error| {
        configuration_error(format!("creating PostgreSQL TLS connector: {error}"))
    })?;
    if config.ssl_inline && config.cert.is_none() {
        return Err(configuration_error(
            "loading inline PostgreSQL client certificate: certificate and key are required".into(),
        ));
    }
    if let (Some(cert), Some(key)) = (&config.cert, &config.key) {
        if config.ssl_inline {
            let mut certificates = X509::stack_from_pem(cert.as_bytes()).map_err(|_| {
                configuration_error("parsing inline PostgreSQL client certificate".into())
            })?;
            if certificates.is_empty() {
                return Err(configuration_error(
                    "parsing inline PostgreSQL client certificate: no PEM certificates".into(),
                ));
            }
            let leaf = certificates.remove(0);
            builder.set_certificate(&leaf).map_err(|_| {
                configuration_error("loading inline PostgreSQL client certificate".into())
            })?;
            for certificate in certificates {
                builder.add_extra_chain_cert(certificate).map_err(|_| {
                    configuration_error("loading inline PostgreSQL client certificate chain".into())
                })?;
            }
            let key = PKey::private_key_from_pem(key.as_bytes())
                .map_err(|_| configuration_error("parsing inline PostgreSQL client key".into()))?;
            builder
                .set_private_key(&key)
                .map_err(|_| configuration_error("loading inline PostgreSQL client key".into()))?;
        } else {
            builder
                .set_certificate_file(cert, openssl::ssl::SslFiletype::PEM)
                .map_err(|error| {
                    configuration_error(format!(
                        "loading PostgreSQL TLS client certificate {cert:?}: {error}"
                    ))
                })?;
            builder
                .set_private_key_file(key, openssl::ssl::SslFiletype::PEM)
                .map_err(|error| {
                    configuration_error(format!(
                        "loading PostgreSQL TLS client key {key:?}: {error}"
                    ))
                })?;
        }
        builder.check_private_key().map_err(|error| {
            configuration_error(format!(
                "checking PostgreSQL client certificate/key: {error}"
            ))
        })?;
    }
    if let Some(ca) = &config.root_cert {
        if config.ssl_inline {
            let certificates = X509::stack_from_pem(ca.as_bytes()).map_err(|_| {
                configuration_error("parsing inline PostgreSQL TLS CA certificate".into())
            })?;
            if certificates.is_empty() {
                return Err(configuration_error(
                    "parsing inline PostgreSQL TLS CA certificate: no PEM certificates".into(),
                ));
            }
            for certificate in certificates {
                builder
                    .cert_store_mut()
                    .add_cert(certificate)
                    .map_err(|_| {
                        configuration_error("loading inline PostgreSQL TLS CA certificate".into())
                    })?;
            }
        } else {
            builder.set_ca_file(ca).map_err(|error| {
                configuration_error(format!("loading PostgreSQL TLS CA {ca:?}: {error}"))
            })?;
        }
    }
    if config.verify_peer {
        builder.set_verify(SslVerifyMode::PEER);
    } else {
        builder.set_verify(SslVerifyMode::NONE);
    }
    let mut connector = MakeTlsConnector::new(builder.build());
    let verify_hostname = config.verify_hostname;
    connector.set_callback(move |cfg, _domain| {
        cfg.set_verify_hostname(verify_hostname);
        Ok(())
    });
    Ok(connector)
}

fn split_host_port(address: &str) -> Result<(String, u16)> {
    let (host, port) = address.rsplit_once(':').ok_or_else(|| {
        configuration_error(format!(
            "invalid PostgreSQL connect address {address:?}; expected host:port"
        ))
    })?;
    let host = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(host);
    if host.is_empty() || host.contains(':') && !address.starts_with('[') {
        return Err(configuration_error(format!(
            "invalid PostgreSQL connect address {address:?}; IPv6 hosts must be bracketed"
        )));
    }
    let port = port.parse::<u16>().map_err(|_| {
        configuration_error(format!(
            "invalid PostgreSQL port in connect address {address:?}"
        ))
    })?;
    Ok((host.to_owned(), port))
}

fn validate_postgres_schema(client: &mut PostgresLease) -> Result<()> {
    client
        .prepare("SELECT shard_id,domain_id,name,task_type,range_id,data,data_encoding FROM task_lists LIMIT 0")
        .map_err(|error| {
            client.poison_if_closed(&error);
            StorageError::BackendSchema(format!("PostgreSQL task_lists schema: {error}"))
        })?;
    client
        .prepare("SELECT domain_id,task_list_name,task_type,task_id,data,data_encoding FROM tasks LIMIT 0")
        .map_err(|error| {
            client.poison_if_closed(&error);
            StorageError::BackendSchema(format!("PostgreSQL tasks schema: {error}"))
        })?;
    for (table, expected) in [
        (
            "task_lists",
            vec!["shard_id", "domain_id", "name", "task_type"],
        ),
        (
            "tasks",
            vec!["domain_id", "task_list_name", "task_type", "task_id"],
        ),
    ] {
        let rows = client
            .query(
                "SELECT kcu.column_name FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name=kcu.constraint_name AND tc.table_schema=kcu.table_schema AND tc.table_name=kcu.table_name WHERE tc.table_schema=current_schema() AND tc.table_name=$1 AND tc.constraint_type='PRIMARY KEY' ORDER BY kcu.ordinal_position",
                &[&table],
            )
            .map_err(|error| {
                client.poison_if_closed(&error);
                StorageError::BackendSchema(format!("reading PostgreSQL {table} primary key: {error}"))
            })?;
        let actual = rows
            .iter()
            .map(|row| row.try_get::<_, String>(0))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| StorageError::BackendSchema(error.to_string()))?;
        if actual.iter().map(String::as_str).collect::<Vec<_>>() != expected {
            return Err(StorageError::BackendSchema(format!(
                "PostgreSQL {table} primary key is {actual:?}, expected {expected:?}"
            )));
        }
    }
    Ok(())
}

fn stale_range(key: &TaskListKey, range_id: i64) -> StorageError {
    StorageError::ConditionFailed(format!(
        "leaseTaskList:renew failed:taskList:{}, taskListType:{}, haveRangeID:0, gotRangeID:{range_id}",
        key.name, key.task_type
    ))
}

fn postgres_task_type(key: &TaskListKey) -> Result<i16> {
    i16::try_from(key.task_type).map_err(|_| {
        configuration_error(format!(
            "PostgreSQL task type {} does not fit the schema SMALLINT column",
            key.task_type
        ))
    })
}

fn configuration_error(message: String) -> StorageError {
    StorageError::BackendConfiguration(message)
}

fn validate_shard_config(config: &PostgresTaskStoreConfig) -> Result<()> {
    if config.n_shards == 0
        || (config.use_multiple_databases
            && (config.n_shards <= 1 || config.shards.len() != config.n_shards))
        || (!config.use_multiple_databases && config.shards.len() != 1)
    {
        return Err(configuration_error(format!(
            "invalid PostgreSQL shard setup: n_shards={}, use_multiple_databases={}, database configs={}",
            config.n_shards,
            config.use_multiple_databases,
            config.shards.len()
        )));
    }
    Ok(())
}

fn database_index(logical_shard: usize, use_multiple_databases: bool) -> usize {
    if use_multiple_databases {
        logical_shard
    } else {
        0
    }
}

fn normalize_postgres_error(error: postgres::Error) -> StorageError {
    let sql_state = error.code().map(|code| code.code()).unwrap_or_default();
    let kind = match sql_state {
        "57014" => BackendErrorKind::Timeout,
        "53300" | "53000" => BackendErrorKind::Throttled,
        _ => BackendErrorKind::Internal,
    };
    StorageError::Backend {
        kind,
        message: error.to_string(),
    }
}

impl crate::history_reader::HistoryNodeStore for PostgresTaskStore {
    fn select_nodes(
        &self,
        shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> std::result::Result<
        Vec<crate::history_reader::HistoryNodeRow>,
        crate::history_reader::HistoryReadError,
    > {
        use crate::history_reader::{HistoryNodeRow, HistoryReadError};
        let index = database_index(shard_id.max(0) as usize, self.use_multiple_databases);
        let mut client = self.pools[index]
            .checkout()
            .map_err(|e| HistoryReadError::Internal(format!("{e:?}")))?;
        let tree = tree_id.as_slice();
        let branch = branch_id.as_slice();
        let params: &[&(dyn ToSql + Sync)] =
            &[&shard_id, &tree, &branch, &min_node, &max_node, &limit];
        let rows = client
            .query(
                "SELECT node_id, txn_id, data, data_encoding FROM history_node WHERE shard_id = $1 AND tree_id = $2 AND branch_id = $3 AND node_id >= $4 AND node_id < $5 ORDER BY shard_id, tree_id, branch_id, node_id, txn_id LIMIT $6",
                params,
            )
            .map_err(|error| {
                client.poison_if_closed(&error);
                HistoryReadError::Internal(format!("{:?}", normalize_postgres_error(error)))
            })?;
        rows.into_iter()
            .map(|row| {
                let get = |e: postgres::Error| HistoryReadError::Internal(e.to_string());
                Ok(HistoryNodeRow {
                    node_id: row.try_get(0).map_err(get)?,
                    // Go's SQL plugin stores txn_id multiplied by -1 and reverts it on read.
                    txn_id: -row.try_get::<_, i64>(1).map_err(get)?,
                    data: row.try_get(2).map_err(get)?,
                    encoding: row.try_get(3).map_err(get)?,
                })
            })
            .collect()
    }

    fn select_current_execution(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
    ) -> std::result::Result<
        Option<crate::history_reader::CurrentExecutionRow>,
        crate::history_reader::HistoryReadError,
    > {
        use crate::history_reader::{CurrentExecutionRow, HistoryReadError};
        let index = database_index(shard_id.max(0) as usize, self.use_multiple_databases);
        let mut client = self.pools[index]
            .checkout()
            .map_err(|e| HistoryReadError::Internal(format!("{e:?}")))?;
        let domain = domain_id.as_slice();
        let params: &[&(dyn ToSql + Sync)] = &[&shard_id, &domain, &workflow_id];
        let rows = client
            .query(
                "SELECT run_id, state FROM current_executions WHERE shard_id = $1 AND domain_id = $2 AND workflow_id = $3",
                params,
            )
            .map_err(|error| {
                client.poison_if_closed(&error);
                HistoryReadError::Internal(format!("{:?}", normalize_postgres_error(error)))
            })?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let get = |e: postgres::Error| HistoryReadError::Internal(e.to_string());
        let run: Vec<u8> = row.try_get(0).map_err(get)?;
        let run_id: [u8; 16] = run.as_slice().try_into().map_err(|_| {
            HistoryReadError::DataInconsistency("invalid current run_id length".into())
        })?;
        Ok(Some(CurrentExecutionRow {
            run_id,
            state: row.try_get(1).map_err(get)?,
        }))
    }

    fn select_active_cluster_policy(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
        run_id: [u8; 16],
    ) -> std::result::Result<Option<(Vec<u8>, String)>, crate::history_reader::HistoryReadError>
    {
        use crate::history_reader::HistoryReadError;
        let index = database_index(shard_id.max(0) as usize, self.use_multiple_databases);
        let mut client = self.pools[index]
            .checkout()
            .map_err(|e| HistoryReadError::Internal(format!("{e:?}")))?;
        let domain = domain_id.as_slice();
        let run = run_id.as_slice();
        let params: &[&(dyn ToSql + Sync)] = &[&shard_id, &domain, &workflow_id, &run];
        let rows = client
            .query(
                "SELECT data, data_encoding FROM active_cluster_selection_policy WHERE shard_id = $1 AND domain_id = $2 AND workflow_id = $3 AND run_id = $4",
                params,
            )
            .map_err(|error| {
                client.poison_if_closed(&error);
                HistoryReadError::Internal(format!("{:?}", normalize_postgres_error(error)))
            })?;
        let get = |e: postgres::Error| HistoryReadError::Internal(e.to_string());
        rows.into_iter()
            .next()
            .map(|row| Ok((row.try_get(0).map_err(get)?, row.try_get(1).map_err(get)?)))
            .transpose()
    }
}

impl crate::visibility_reader::VisibilityStore for PostgresTaskStore {
    fn admin_delete(
        &self,
        domain_id: &str,
        run_id: &str,
    ) -> std::result::Result<(), crate::visibility_reader::VisibilityError> {
        crate::history_sql_backend::SqlBackend::postgres(self)
            .delete_visibility(domain_id, run_id)
            .map_err(|error| crate::visibility_reader::VisibilityError::Internal(error.to_string()))
    }

    fn select(
        &self,
        filter: &crate::visibility_reader::VisibilityFilter,
    ) -> std::result::Result<
        Vec<crate::visibility_reader::VisibilityRow>,
        crate::visibility_reader::VisibilityError,
    > {
        let (sql, params) = crate::visibility_reader::build_list_query(
            filter,
            crate::visibility_reader::SqlDialect::Postgres,
        );
        self.visibility_query(
            &sql,
            &params,
            crate::visibility_reader::is_closed_query(filter),
        )
    }

    fn get_closed(
        &self,
        domain_id: &str,
        run_id: &str,
    ) -> std::result::Result<
        Option<crate::visibility_reader::VisibilityRow>,
        crate::visibility_reader::VisibilityError,
    > {
        let (sql, params) = crate::visibility_reader::build_get_closed_query(
            domain_id,
            run_id,
            crate::visibility_reader::SqlDialect::Postgres,
        );
        Ok(self
            .visibility_query(&sql, &params, true)?
            .into_iter()
            .next())
    }
}

impl PostgresTaskStore {
    fn visibility_query(
        &self,
        sql: &str,
        params: &[crate::visibility_reader::SqlParam],
        closed: bool,
    ) -> std::result::Result<
        Vec<crate::visibility_reader::VisibilityRow>,
        crate::visibility_reader::VisibilityError,
    > {
        use crate::visibility_reader::{SqlParam, VisibilityError, VisibilityRow};
        let internal = |m: String| VisibilityError::Internal(m);
        let index = database_index(0, self.use_multiple_databases);
        let mut client = self.pools[index]
            .checkout()
            .map_err(|e| internal(format!("{e:?}")))?;
        let bound: Vec<&(dyn ToSql + Sync)> = params
            .iter()
            .map(|p| match p {
                SqlParam::Text(s) => s as &(dyn ToSql + Sync),
                SqlParam::Int(i) | SqlParam::TimeUs(i) => i as &(dyn ToSql + Sync),
                SqlParam::Int32(i) => i as &(dyn ToSql + Sync),
            })
            .collect();
        let rows = client.query(sql, &bound).map_err(|error| {
            client.poison_if_closed(&error);
            internal(format!("{:?}", normalize_postgres_error(error)))
        })?;
        let err = |e: postgres::Error| VisibilityError::Internal(e.to_string());
        rows.into_iter()
            .map(|row| {
                let mut out = VisibilityRow {
                    workflow_id: row.try_get::<_, String>(0).map_err(err)?.trim().to_string(),
                    run_id: row.try_get::<_, String>(1).map_err(err)?.trim().to_string(),
                    start_time_us: row.try_get(2).map_err(err)?,
                    execution_time_us: row.try_get(3).map_err(err)?,
                    workflow_type_name: row.try_get(4).map_err(err)?,
                    memo: row
                        .try_get::<_, Option<Vec<u8>>>(5)
                        .map_err(err)?
                        .unwrap_or_default(),
                    encoding: row.try_get(6).map_err(err)?,
                    is_cron: row
                        .try_get::<_, Option<bool>>(7)
                        .map_err(err)?
                        .unwrap_or(false),
                    update_time_us: row.try_get::<_, Option<i64>>(8).map_err(err)?.unwrap_or(0),
                    shard_id: row.try_get::<_, Option<i32>>(9).map_err(err)?.unwrap_or(0),
                    ..Default::default()
                };
                if closed {
                    out.close_time_us = row.try_get(10).map_err(err)?;
                    out.close_status = row.try_get(11).map_err(err)?;
                    out.history_length = row.try_get(12).map_err(err)?;
                }
                Ok(out)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(attributes: &[(&str, &str)]) -> PostgresShardConfig {
        PostgresShardConfig {
            connect_addr: "localhost:5432".into(),
            user: "cadence".into(),
            password: "secret".into(),
            database_name: "cadence".into(),
            connect_attributes: attributes
                .iter()
                .map(|(key, value)| ((*key).into(), (*value).into()))
                .collect(),
            tls: None,
        }
    }

    #[test]
    #[ignore = "requires CADENCE_POSTGRES_POOL_TEST_DSN; exercised by rust-ci"]
    fn postgres_healthy_connection_return_wakes_waiter() {
        let options: Config = std::env::var("CADENCE_POSTGRES_POOL_TEST_DSN")
            .expect("PostgreSQL pool test DSN")
            .parse()
            .unwrap();
        let pool = PostgresConnectionPool::new(options, None, 1, 1, None);
        let lease = pool.checkout().unwrap();
        let waiting_pool = pool.clone();
        let (ready, waiting) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            // Hold the pool lock until wait atomically releases it. The lease
            // cannot return before this waiter is registered on the condvar.
            let state = waiting_pool.state.lock().unwrap();
            ready.send(()).unwrap();
            let (state, timeout) = waiting_pool
                .available
                .wait_timeout(state, Duration::from_secs(2))
                .unwrap();
            assert!(
                !timeout.timed_out(),
                "healthy return did not wake the pool waiter"
            );
            assert_eq!(state.idle.len(), 1);
            drop(state);
            let mut reused = waiting_pool
                .checkout_with_timeout(Duration::from_secs(1))
                .unwrap();
            assert_eq!(
                reused
                    .query_one("SELECT 1::INT", &[])
                    .unwrap()
                    .get::<_, i32>(0),
                1
            );
        });
        waiting.recv_timeout(Duration::from_secs(2)).unwrap();
        drop(lease);
        waiter.join().unwrap();
    }

    #[test]
    fn postgres_address_parser_matches_host_port_requirements() {
        assert_eq!(
            split_host_port("db.example:5432").unwrap(),
            ("db.example".into(), 5432)
        );
        assert_eq!(split_host_port("[::1]:5432").unwrap(), ("::1".into(), 5432));
        assert!(split_host_port("::1:5432").is_err());
        assert!(split_host_port("db.example:nope").is_err());
    }

    #[test]
    fn postgres_tls_connect_attributes_are_accepted() {
        assert!(postgres_options(&shard(&[("sslmode", "disable")])).is_ok());
        assert!(postgres_options(&shard(&[("sslmode", "require")])).is_ok());
        assert!(postgres_options(&shard(&[("sslrootcert", "/tmp/ca.pem")])).is_ok());
        assert!(postgres_options(&shard(&[("mystery", "ignored")])).is_err());
    }

    #[test]
    fn postgres_sslmode_matches_libpq_driver_modes() {
        assert!(postgres_options(&shard(&[("sslmode", "allow")])).is_err());
        assert!(postgres_options(&shard(&[("sslmode", "prefer")])).is_err());
        assert!(postgres_options(&shard(&[("sslmode", "REQUIRE")])).is_err());
        let (options, _) = postgres_options(&shard(&[("sslmode", "")])).unwrap();
        assert_eq!(options.get_ssl_mode(), SslMode::Require);

        let mut config = shard(&[]);
        config.tls = Some(PostgresTlsConfig {
            enabled: true,
            ssl_mode: "require".into(),
            ca_file: "/nonexistent/postgres-ca.pem".into(),
            cert_file: String::new(),
            key_file: String::new(),
        });
        let (options, tls) = postgres_options(&config).unwrap();
        assert_eq!(options.get_ssl_mode(), SslMode::Require);
        let tls = tls.unwrap();
        assert!(
            !tls.verify_peer,
            "lib/pq ignores a missing root certificate in require mode"
        );
        assert!(tls.root_cert.is_none());

        // Go applies ConnectAttributes after TLS-derived parameters.
        let mut config = shard(&[]);
        config.tls = Some(PostgresTlsConfig {
            enabled: true,
            ssl_mode: "require".into(),
            ca_file: String::new(),
            cert_file: String::new(),
            key_file: String::new(),
        });
        config
            .connect_attributes
            .insert("sslmode".into(), "allow".into());
        assert!(postgres_options(&config).is_err());

        let (options, tls) = postgres_options(&shard(&[("sslmode", "verify-ca")])).unwrap();
        assert_eq!(options.get_ssl_mode(), SslMode::Require);
        assert!(tls.unwrap().verify_peer);
        let (options, tls) = postgres_options(&shard(&[("sslmode", "verify-full")])).unwrap();
        assert_eq!(options.get_ssl_mode(), SslMode::Require);
        let tls = tls.unwrap();
        assert!(tls.verify_peer);
        assert!(tls.verify_hostname);
    }

    #[test]
    fn postgres_tls_inline_attributes_follow_libpq_ssl_inline_contract() {
        let mut config = shard(&[
            ("sslmode", "verify-ca"),
            ("sslrootcert", "inline-ca-pem"),
            ("sslcert", "inline-client-cert-pem"),
            ("sslkey", "inline-client-key-pem"),
            ("sslinline", "true"),
        ]);
        let (_, tls) = postgres_options(&config).unwrap();
        let tls = tls.unwrap();
        assert!(tls.ssl_inline);
        assert_eq!(tls.root_cert.as_deref(), Some("inline-ca-pem"));
        assert_eq!(tls.cert.as_deref(), Some("inline-client-cert-pem"));
        assert_eq!(tls.key.as_deref(), Some("inline-client-key-pem"));

        // lib/pq's require-mode os.Stat check treats inline PEM as a missing
        // path and removes sslrootcert before its CA-loading pass.
        config
            .connect_attributes
            .insert("sslmode".into(), "require".into());
        let (_, tls) = postgres_options(&config).unwrap();
        let tls = tls.unwrap();
        assert!(!tls.verify_peer);
        assert!(tls.root_cert.is_none());
    }

    #[test]
    #[ignore = "live TLS oracle; run against the labelled disposable PostgreSQL instance"]
    fn postgres_tls_live_oracle() {
        let mut config = shard(&[]);
        config.connect_addr =
            std::env::var("CADENCE_POSTGRES_ADDR").expect("CADENCE_POSTGRES_ADDR is required");
        config.user = std::env::var("CADENCE_POSTGRES_USER").unwrap_or_else(|_| "postgres".into());
        config.password = std::env::var("CADENCE_POSTGRES_PASSWORD").unwrap_or_default();
        config.database_name =
            std::env::var("CADENCE_POSTGRES_DATABASE").unwrap_or_else(|_| "cadence".into());
        let mode = std::env::var("CADENCE_POSTGRES_SSLMODE")
            .expect("CADENCE_POSTGRES_SSLMODE is required");
        if mode != "disable" {
            config.tls = Some(PostgresTlsConfig {
                enabled: true,
                ssl_mode: mode.clone(),
                ca_file: std::env::var("CADENCE_POSTGRES_CA_FILE").unwrap_or_default(),
                cert_file: String::new(),
                key_file: String::new(),
            });
        }
        if std::env::var("CADENCE_POSTGRES_SSLINLINE").as_deref() == Ok("true") {
            config
                .connect_attributes
                .insert("sslinline".into(), "true".into());
            for (attribute, variable) in [
                ("sslrootcert", "CADENCE_POSTGRES_CA_INLINE"),
                ("sslcert", "CADENCE_POSTGRES_CERT_INLINE"),
                ("sslkey", "CADENCE_POSTGRES_KEY_INLINE"),
            ] {
                if let Ok(value) = std::env::var(variable) {
                    config.connect_attributes.insert(attribute.into(), value);
                }
            }
        }
        let expected_success = std::env::var("CADENCE_POSTGRES_TLS_EXPECT_SUCCESS")
            .map(|value| value == "true")
            .unwrap_or(true);
        let attempt = postgres_options(&config).and_then(|(options, tls)| match tls {
            Some(tls) => postgres_tls_connector(&tls).and_then(|connector| {
                options.connect(connector).map_err(|error| {
                    configuration_error(format!("live PostgreSQL TLS connection: {error}"))
                })
            }),
            None => options.connect(NoTls).map_err(|error| {
                configuration_error(format!("live PostgreSQL connection: {error}"))
            }),
        });
        match (expected_success, attempt) {
            (true, Ok(mut client)) => {
                let value: i32 = client.query_one("SELECT 1", &[]).unwrap().get(0);
                assert_eq!(value, 1);
                println!("live PostgreSQL TLS case succeeded for sslmode={mode}");
            }
            (false, Err(error)) => {
                println!(
                    "live PostgreSQL TLS case rejected as expected for sslmode={mode}: {error}"
                );
            }
            (true, Err(error)) => {
                panic!("expected live PostgreSQL TLS success for sslmode={mode}: {error}")
            }
            (false, Ok(_)) => panic!("expected live PostgreSQL TLS rejection for sslmode={mode}"),
        }
    }

    #[test]
    fn postgres_config_requires_matching_physical_shard_count() {
        let result = PostgresTaskStore::connect(PostgresTaskStoreConfig {
            shards: vec![shard(&[])],
            n_shards: 2,
            use_multiple_databases: true,
            max_conns: 1,
            max_idle_conns: 1,
            max_conn_lifetime: None,
            encoding: BlobEncoding::ThriftRW,
        });
        let error = match result {
            Ok(_) => panic!("mismatched PostgreSQL shard count unexpectedly connected"),
            Err(error) => error,
        };
        assert!(matches!(error, StorageError::BackendConfiguration(_)));
        let single_database = PostgresTaskStoreConfig {
            shards: vec![shard(&[])],
            n_shards: 4,
            use_multiple_databases: false,
            max_conns: 1,
            max_idle_conns: 1,
            max_conn_lifetime: None,
            encoding: BlobEncoding::ThriftRW,
        };
        assert!(validate_shard_config(&single_database).is_ok());
        assert_eq!(database_index(3, false), 0);
        assert_eq!(database_index(3, true), 3);
    }

    #[test]
    fn matching_postgres_sql_matches_go_task_go() {
        use crate::matching_task_store::go_sql_pin::{assert_in_go, assert_named};
        let go = include_str!("../../../../go/common/persistence/sql/sqlplugin/postgres/task.go");
        for statement in [
            SELECT_TASK_LIST,
            LOCK_TASK_LIST,
            DELETE_TASK_LIST,
            SELECT_TASKS,
            COUNT_TASKS,
            DELETE_TASK,
            RANGE_DELETE_TASKS,
        ] {
            assert_in_go(go, statement);
        }
        assert_named(
            go,
            "INTO task_lists(shard_id, domain_id, name, task_type, range_id, data, data_encoding) VALUES (:shard_id, :domain_id, :name, :task_type, :range_id, :data, :data_encoding)",
            INSERT_TASK_LIST.trim_start_matches("INSERT "),
            true,
        );
        assert_named(
            go,
            "tasks(domain_id, task_list_name, task_type, task_id, data, data_encoding) VALUES(:domain_id, :task_list_name, :task_type, :task_id, :data, :data_encoding)",
            INSERT_TASK.trim_start_matches("INSERT INTO "),
            true,
        );
        assert_named(
            go,
            "UPDATE task_lists SET range_id = :range_id, data = :data, data_encoding = :data_encoding WHERE shard_id = :shard_id AND domain_id = :domain_id AND name = :name AND task_type = :task_type",
            UPDATE_TASK_LIST,
            true,
        );
    }

    #[test]
    fn postgres_schema_matches_go_task_table_keys() {
        let schema = include_str!("../../../../go/schema/postgres/cadence/schema.sql");
        let task_lists = schema
            .split_once("CREATE TABLE task_lists (")
            .unwrap()
            .1
            .split_once(");")
            .unwrap()
            .0;
        assert!(task_lists.contains("PRIMARY KEY (shard_id, domain_id, name, task_type)"));
        let tasks = schema
            .split_once("CREATE TABLE tasks (")
            .unwrap()
            .1
            .split_once(");")
            .unwrap()
            .0;
        assert!(tasks.contains("PRIMARY KEY (domain_id, task_list_name, task_type, task_id)"));
        assert!(!tasks.contains("shard_id"));
    }
}

#[cfg(test)]
mod runtime_boundary_tests {
    use super::*;

    #[tokio::test]
    async fn domain_reads_inside_runtime_return_database_errors_without_panicking() {
        // A refused local connection exercises synchronous client construction
        // without needing a database fixture or depending on external networking.
        let mut options = Config::new();
        options.host("127.0.0.1").port(0).user("cadence");
        options.connect_timeout(Duration::from_secs(1));
        let pool = PostgresConnectionPool::new(options, None, 1, 1, None);
        let domains =
            crate::matching_domain_postgres::PostgresDomainMetadataStore::from_shared_pool(
                pool, "active",
            );
        assert!(domains.get_domain(Some("test"), None).is_err());
        assert!(domains.list_domains(10, None).is_err());
        assert!(domains.get_metadata_version().is_err());
        drop(domains);
    }

    #[tokio::test]
    async fn synchronous_boundary_leaves_caller_runtime() {
        assert!(outside_runtime(
            || tokio::runtime::Handle::try_current().is_err()
        ));
    }

    /// Multi-thread runtimes use block_in_place (no per-call OS thread); the
    /// sync driver's nested runtime block_on must still be allowed, including
    /// when wrapped by history_sql_backend::blocking (nested block_in_place).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_thread_boundary_allows_nested_runtime_on_same_thread() {
        let caller = std::thread::current().id();
        let (same_thread, value) = crate::history_sql_backend::blocking(|| {
            outside_runtime(|| {
                let inner = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("inner runtime");
                let value = inner.block_on(async { 7 });
                (std::thread::current().id() == caller, value)
            })
        });
        assert!(same_thread);
        assert_eq!(value, 7);
    }
}
