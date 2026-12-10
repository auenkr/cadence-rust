//! Persistence layer for the Cadence Rust port.
//!
//! Mirrors the `go/common/persistence` manager semantics. The default
//! implementation is in-memory so the Rust server runs standalone; durable
//! backends (SQL/NoSQL) implement the same traits in follow-ups.

pub mod async_workflow_queue;
pub mod caller_type;
#[cfg(feature = "cassandra")]
pub mod cassandra;
#[cfg(feature = "cassandra")]
pub mod cassandra_errors;
pub mod cloudsql_mysql;
pub mod config_store;
pub mod domain_audit;
pub mod domain_replication;
pub mod domain_update;
pub mod domains;
pub mod dynamic_config;
pub mod dynamic_config_keys;
#[cfg(feature = "dynamodb")]
pub mod dynamodb;
pub mod executions;
pub mod history_branch;
#[cfg(feature = "cassandra")]
pub mod history_cassandra;
pub mod history_contract;
#[cfg(feature = "cassandra")]
pub mod history_execution_cassandra;
#[cfg(feature = "cassandra")]
pub mod history_execution_cassandra_tasks;
#[cfg(feature = "cassandra")]
pub mod history_execution_cassandra_write;
pub mod history_reader;
#[cfg(feature = "cassandra")]
pub mod history_shard_cassandra;
#[cfg(feature = "remote-sql")]
pub mod history_shard_sql;
pub mod history_sql;
pub mod history_sql_queries;
#[cfg(feature = "remote-sql")]
pub mod history_state_maps_sql;
#[cfg(feature = "remote-sql")]
pub mod history_state_non_maps_sql;
pub mod history_task_dlq_cassandra;
#[cfg(feature = "cassandra")]
pub mod history_v2_cassandra;
#[cfg(feature = "cassandra")]
pub mod history_visibility_cassandra;
pub mod isolation_group_store;
pub mod rate_limited;
pub mod raw_history;
pub mod schedules;
pub mod semaphore_tasks;
pub mod semaphores;
pub mod semaphores_native;
pub mod sql_execution_store;
pub mod version_history;
pub mod visibility;
#[cfg(feature = "cassandra")]
pub mod visibility_cassandra;
pub mod visibility_reader;

pub use domains::{
    DomainRecord, FailoverError, FrontendDomainError, FrontendDomainManager, InMemoryDomainStore,
    PendingActiveDomain, PersistedFrontendDomainManager,
};
pub use executions::{
    AsyncRequest, AsyncRequestKind, ExecutionRecord, HistoryPageError, InMemoryExecutionStore,
    MutableStateView, QueryError, RecordError, RecordedActivity, RecordedDecision, ResetError,
    StartError, StoredPartitionConfig, TaskError, WorkflowMutationError,
};
pub use schedules::{ScheduleError, ScheduleRecord};
pub use semaphores::{
    AcquireError, GrantOutcome, SemaphoreBucketPage, SemaphoreError, SemaphoreHold,
    SemaphoreMetadata, SemaphorePersistence, SemaphoreRow, SqlUnsupportedSemaphorePersistence,
};

pub mod matching_blob;
#[cfg(feature = "cassandra")]
pub mod matching_cassandra;
#[cfg(feature = "cassandra")]
pub mod matching_cassandra_exec;
#[cfg(feature = "remote-sql")]
pub mod matching_mysql;
pub mod matching_native_queue;
pub mod matching_native_task_store;
#[cfg(feature = "remote-sql")]
pub mod matching_postgres;
pub mod matching_queue;
pub mod matching_sqlite;
pub mod matching_task_store;
pub mod matching_writer_actor;
#[cfg(feature = "mongodb")]
pub mod mongodb;
/// Compact builds omit the MongoDB driver; only the plugin name remains so
/// configuration can be recognised and rejected with a clear error.
#[cfg(not(feature = "mongodb"))]
pub mod mongodb {
    pub const PLUGIN_NAME: &str = "mongodb";
    /// Uninhabited placeholders so shared store structs keep one shape; no
    /// value of these types can exist in a build without the driver.
    #[derive(Clone, Debug)]
    pub enum MongoVisibilityStore {}
    #[derive(Clone, Debug)]
    pub enum MongoHistoryTaskDlqStore {}
    #[derive(Clone, Debug)]
    pub enum MongoSemaphoreStore {}
}
pub mod sqlblobs;

pub mod matching_gc;

#[cfg(feature = "cassandra")]
pub mod matching_domain_cassandra;
pub mod matching_domain_metadata;
#[cfg(feature = "remote-sql")]
pub mod matching_domain_mysql;
#[cfg(feature = "remote-sql")]
pub mod matching_domain_postgres;
pub mod matching_retry;

pub mod history_sql_backend;
pub mod history_sql_sqlite;
pub mod history_sqlite_stores;
pub mod history_tree_token;
pub mod sql_history_store;

pub mod history_task_sql;

pub mod sql_workflow_store;
