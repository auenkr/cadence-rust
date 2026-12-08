//! Go-schema Cassandra domain writes for the Frontend domain manager.

use crate::cassandra::{
    CassandraBlockingSession, CassandraClusterReplicationConfigUdt, CassandraDomainConfigUdt,
    CassandraDomainReplicationConfigUdt, CassandraDomainUdt,
};
use crate::domain_audit::{DomainAuditLog, DomainAuditLogPage};
use crate::history_contract::PersistenceError;
use crate::matching_blob::BlobEncoding;
use crate::matching_cassandra_exec::{
    bound, lwt_outcome, BoundValues, CqlExecutor, CqlStatement, ExecFailure, ScyllaExecutor,
};
use crate::matching_domain_metadata::{
    DomainMetadataPersistence, GoDomainBlob, MatchingDomainMetadata,
};
use cadence_thrift::{protocol::Writer, value::write_struct, ToThrift};
use chrono::{DateTime, Utc};
use scylla::frame::types::{Consistency, SerialConsistency};
use scylla::response::{PagingState, PagingStateResponse};
use scylla::statement::{
    batch::{Batch, BatchType},
    Statement,
};
use std::sync::Arc;
use uuid::Uuid;

fn queue_write_error(error: impl std::fmt::Display + std::any::Any) -> PersistenceError {
    use crate::cassandra_errors::{classify, CassandraErrorKind};
    let message = error.to_string();
    match classify(&error) {
        CassandraErrorKind::Timeout => PersistenceError::Timeout(message),
        CassandraErrorKind::Throttled => PersistenceError::ServiceBusy(message),
        CassandraErrorKind::DbUnavailable => PersistenceError::DbUnavailable(message),
        CassandraErrorKind::Internal => PersistenceError::Internal(message),
    }
}

fn queue_execution_error(error: ExecFailure) -> PersistenceError {
    match error {
        ExecFailure::Execution(error) => queue_write_error(*error),
        ExecFailure::Other(message) => PersistenceError::Internal(message),
    }
}

fn queue_write_error_text(error: PersistenceError) -> String {
    match error {
        PersistenceError::Timeout(message)
        | PersistenceError::ServiceBusy(message)
        | PersistenceError::DbUnavailable(message)
        | PersistenceError::ConditionFailed(message)
        | PersistenceError::Internal(message) => message,
        other => other.to_string(),
    }
}

const INSERT_DOMAIN_AUDIT_LOG: &str =
    "INSERT INTO domain_audit_log (domain_id, event_id, state_before, state_before_encoding, \
     state_after, state_after_encoding, operation_type, created_time, last_updated_time, \
     identity, identity_type, comment) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?";
const SELECT_DOMAIN_AUDIT_LOGS: &str =
    "SELECT event_id, state_before, state_before_encoding, state_after, state_after_encoding, \
     created_time, last_updated_time, identity, identity_type, comment FROM domain_audit_log \
     WHERE domain_id = ? AND operation_type = ? AND created_time >= ? AND created_time < ?";

const DOMAIN_PARTITION: i32 = 0;
const DOMAIN_METADATA_NAME: &str = "cadence-domain-metadata";
const DOMAIN_REPLICATION_QUEUE_TYPE: i32 = 1;
const DOMAIN_REPLICATION_DLQ_TYPE: i32 = -1;
const DOMAIN_QUEUE_METADATA_SELECT: &str =
    "SELECT cluster_ack_level, version FROM queue_metadata WHERE queue_type=?";
const DOMAIN_QUEUE_METADATA_INSERT: &str = "INSERT INTO queue_metadata (queue_type, cluster_ack_level, version, created_time) VALUES (?, ?, ?, ?) IF NOT EXISTS";
const DOMAIN_QUEUE_METADATA_UPDATE: &str = "UPDATE queue_metadata SET cluster_ack_level=?, version=?, last_updated_time=? WHERE queue_type=? IF version=?";
const DOMAIN_QUEUE_LAST_ID: &str =
    "SELECT message_id FROM queue WHERE queue_type=? ORDER BY message_id DESC LIMIT 1";
const DOMAIN_QUEUE_INSERT: &str = "INSERT INTO queue (queue_type, message_id, message_payload, created_time) VALUES (?, ?, ?, ?) IF NOT EXISTS";
const DOMAIN_QUEUE_DELETE_BEFORE: &str =
    "DELETE FROM queue WHERE queue_type = ? and message_id < ?";
const DOMAIN_QUEUE_WATERMARK: &str =
    "SELECT domain_replication_watermark FROM queue WHERE queue_type = ? LIMIT 1";
const DOMAIN_QUEUE_ADVANCE_WATERMARK: &str = "UPDATE queue SET domain_replication_watermark = ? WHERE queue_type = ? IF domain_replication_watermark = ?";
const QUEUE_CAS_ATTEMPTS: usize = 8;
const DOMAIN_QUEUE_READ: &str =
    "SELECT message_id, message_payload FROM queue WHERE queue_type=? AND message_id>? LIMIT ?";
const DOMAIN_DLQ_READ: &str = "SELECT message_id, message_payload FROM queue WHERE queue_type=? AND message_id>? AND message_id<=? LIMIT ?";
const DOMAIN_DLQ_READ_PAGED: &str = "SELECT message_id, message_payload FROM queue WHERE queue_type=? AND message_id>? AND message_id<=?";
const CREATE_DOMAIN: &str =
    "INSERT INTO domains (id, domain, created_time) VALUES (?, {name: ?}, ?) IF NOT EXISTS";
const CREATE_DOMAIN_V2: &str = "INSERT INTO domains_by_name_v2 (domains_partition, name, domain, config, replication_config, is_global_domain, config_version, failover_version, failover_notification_version, previous_failover_version, failover_end_time, last_updated_time, notification_version, created_time) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS";
const UPDATE_DOMAIN_V2: &str = "UPDATE domains_by_name_v2 SET domain=?, config=?, replication_config=?, config_version=?, failover_version=?, failover_notification_version=?, previous_failover_version=?, failover_end_time=?, last_updated_time=?, notification_version=? WHERE domains_partition=? AND name=?";
const UPDATE_METADATA: &str = "UPDATE domains_by_name_v2 SET notification_version=? WHERE domains_partition=? AND name=? IF notification_version=?";

/// Cassandra domain persistence uses Go's `domains` and `domains_by_name_v2`
/// tables and the same conditional metadata-version fence as Go's CDB.
pub struct CassandraDomainMetadataPersistence {
    driver: Arc<CassandraBlockingSession>,
    serialization_encoding: Arc<dyn Fn() -> String + Send + Sync>,
    metadata_reader: crate::matching_domain_metadata::CassandraDomainMetadataStore,
    fence_queue: bool,
    all_consistency_delete: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl std::fmt::Debug for CassandraDomainMetadataPersistence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CassandraDomainMetadataPersistence")
            .finish_non_exhaustive()
    }
}

impl CassandraDomainMetadataPersistence {
    pub fn new(
        driver: Arc<CassandraBlockingSession>,
        serialization_encoding: Arc<dyn Fn() -> String + Send + Sync>,
        current_cluster: impl Into<String>,
    ) -> Self {
        Self {
            metadata_reader: crate::matching_domain_metadata::CassandraDomainMetadataStore::new(
                driver.clone(),
                current_cluster,
            ),
            driver,
            serialization_encoding,
            fence_queue: false,
            all_consistency_delete: Arc::new(|| false),
        }
    }

    pub fn with_queue_settings(
        mut self,
        fence_queue: bool,
        all_consistency_delete: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> anyhow::Result<Self> {
        if fence_queue {
            self.driver
                .run(self.driver.session().prepare(DOMAIN_QUEUE_WATERMARK))
                .map_err(|error| {
                    anyhow::anyhow!("preparing Cassandra domain replication fence: {error}")
                })?;
        }
        self.fence_queue = fence_queue;
        self.all_consistency_delete = all_consistency_delete;
        Ok(self)
    }

    /// Append a ThriftRW domain task to Go's shared Cassandra queue schema.
    /// Cassandra uses a conditional row insert; concurrent ID collisions are
    /// surfaced as a condition failure, matching Go's current NoSQL queue
    /// behavior.
    pub fn enqueue_domain_replication_message(&self, payload: Vec<u8>) -> Result<i64, String> {
        if self.fence_queue {
            return self.enqueue_fenced(payload).map_err(queue_write_error_text);
        }
        self.enqueue_queue_message(DOMAIN_REPLICATION_QUEUE_TYPE, payload, false)
            .map_err(queue_write_error_text)
    }

    /// Go `nosqlQueueStore.EnqueueMessageToDLQ`: ensure the DLQ metadata row,
    /// then insert at last DLQ message ID + 1 (ack levels are not consulted).
    pub fn enqueue_domain_replication_dlq_message(&self, payload: Vec<u8>) -> Result<i64, String> {
        self.enqueue_queue_message(DOMAIN_REPLICATION_DLQ_TYPE, payload, true)
            .map_err(queue_write_error_text)
    }

    fn enqueue_queue_message(
        &self,
        queue_type: i32,
        payload: Vec<u8>,
        dlq: bool,
    ) -> Result<i64, PersistenceError> {
        let current_time = Utc::now();
        let ack_levels = self.ensure_queue_ack_levels(queue_type, current_time)?;
        let last_id = self.queue_last_message_id(queue_type)?;
        let id = if dlq {
            last_id + 1
        } else {
            crate::matching_domain_mysql::next_domain_replication_message_id(
                last_id,
                ack_levels.values().copied(),
            )
        };
        let session = self.driver.session();
        let result = self
            .driver
            .run(
                session.query_unpaged(DOMAIN_QUEUE_INSERT, (queue_type, id, payload, current_time)),
            )
            .map_err(queue_write_error)?;
        let rows = result.into_rows_result().map_err(queue_write_error)?;
        let applied = rows
            .maybe_first_row::<(bool,)>()
            .map_err(queue_write_error)?
            .map(|(value,)| value)
            .ok_or_else(|| {
                PersistenceError::Internal(
                    "Cassandra queue insert LWT returned no result row".into(),
                )
            })?;
        if applied {
            Ok(id)
        } else {
            Err(PersistenceError::ConditionFailed(format!(
                "domain replication queue message ID {id} already exists"
            )))
        }
    }

    fn ensure_queue_ack_levels(
        &self,
        queue_type: i32,
        current_time: DateTime<Utc>,
    ) -> Result<std::collections::HashMap<String, i64>, PersistenceError> {
        use std::collections::HashMap;
        let session = self.driver.session();
        let ack_result = self
            .driver
            .run(session.query_unpaged(DOMAIN_QUEUE_METADATA_SELECT, (queue_type,)))
            .map_err(queue_write_error)?;
        let ack_rows = ack_result.into_rows_result().map_err(queue_write_error)?;
        let mut ack_rows = ack_rows
            .rows::<(Option<HashMap<String, i64>>, i64)>()
            .map_err(queue_write_error)?;
        if let Some(row) = ack_rows.next() {
            Ok(row.map_err(queue_write_error)?.0.unwrap_or_default())
        } else {
            let empty = HashMap::<String, i64>::new();
            let result = self
                .driver
                .run(session.query_unpaged(
                    DOMAIN_QUEUE_METADATA_INSERT,
                    (queue_type, empty, 0_i64, current_time),
                ))
                .map_err(queue_write_error)?;
            let rows = result.into_rows_result().map_err(queue_write_error)?;
            let applied = rows
                .maybe_first_row::<(bool,)>()
                .map_err(queue_write_error)?
                .map(|(value,)| value)
                .ok_or_else(|| {
                    PersistenceError::Internal(
                        "Cassandra queue metadata LWT returned no result row".into(),
                    )
                })?;
            let _ = applied; // another writer may have initialized the row; the read below is authoritative.
            let result = self
                .driver
                .run(session.query_unpaged(DOMAIN_QUEUE_METADATA_SELECT, (queue_type,)))
                .map_err(queue_write_error)?;
            let rows = result.into_rows_result().map_err(queue_write_error)?;
            rows.maybe_first_row::<(Option<HashMap<String, i64>>, i64)>()
                .map_err(queue_write_error)?
                .map(|(levels, _)| levels.unwrap_or_default())
                .ok_or_else(|| {
                    PersistenceError::Internal(
                        "Cassandra queue metadata row was not created".into(),
                    )
                })
        }
    }

    fn queue_last_message_id(&self, queue_type: i32) -> Result<i64, PersistenceError> {
        let session = self.driver.session();
        let last_result = self
            .driver
            .run(session.query_unpaged(DOMAIN_QUEUE_LAST_ID, (queue_type,)))
            .map_err(queue_write_error)?;
        let rows = last_result.into_rows_result().map_err(queue_write_error)?;
        Ok(rows
            .maybe_first_row::<(Option<i64>,)>()
            .map_err(queue_write_error)?
            .and_then(|(id,)| id)
            .unwrap_or(-1))
    }

    fn queue_watermark(&self) -> Result<Option<i64>, PersistenceError> {
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(DOMAIN_QUEUE_WATERMARK, (DOMAIN_REPLICATION_QUEUE_TYPE,)))
            .map_err(queue_write_error)?;
        let rows = result.into_rows_result().map_err(queue_write_error)?;
        Ok(rows
            .maybe_first_row::<(Option<i64>,)>()
            .map_err(queue_write_error)?
            .and_then(|(watermark,)| watermark))
    }

    fn fenced_queue_candidate(
        &self,
        current_time: DateTime<Utc>,
    ) -> Result<(Option<i64>, i64), PersistenceError> {
        // Read the fence first. A writer or purger that changes it before the
        // conditional batch commits invalidates this candidate even if its row
        // has already been deleted.
        let watermark = self.queue_watermark()?;
        let levels = self.ensure_queue_ack_levels(DOMAIN_REPLICATION_QUEUE_TYPE, current_time)?;
        let tail = self.queue_last_message_id(DOMAIN_REPLICATION_QUEUE_TYPE)?;
        let id = levels
            .into_values()
            .chain(watermark)
            .fold(tail, i64::max)
            .checked_add(1)
            .ok_or_else(|| {
                PersistenceError::Internal("domain replication queue ID exhausted".into())
            })?;
        Ok((watermark, id))
    }

    fn try_enqueue_fenced(
        &self,
        watermark: Option<i64>,
        id: i64,
        payload: &[u8],
        current_time: DateTime<Utc>,
    ) -> Result<bool, PersistenceError> {
        // Cassandra commits the static watermark and the new clustering row in
        // one Paxos transaction on the outbound queue partition.
        let mut batch = Batch::new(BatchType::Logged);
        batch.set_serial_consistency(Some(SerialConsistency::Serial));
        batch.append_statement(Statement::new(DOMAIN_QUEUE_ADVANCE_WATERMARK));
        batch.append_statement(Statement::new(DOMAIN_QUEUE_INSERT));
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.batch(
                &batch,
                (
                    (id, DOMAIN_REPLICATION_QUEUE_TYPE, watermark),
                    (DOMAIN_REPLICATION_QUEUE_TYPE, id, payload, current_time),
                ),
            ))
            .map_err(queue_write_error)?;
        Ok(lwt_outcome(result).map_err(queue_write_error)?.applied)
    }

    fn enqueue_fenced(&self, payload: Vec<u8>) -> Result<i64, PersistenceError> {
        let current_time = Utc::now();
        for _ in 0..QUEUE_CAS_ATTEMPTS {
            let (watermark, id) = self.fenced_queue_candidate(current_time)?;
            if self.try_enqueue_fenced(watermark, id, &payload, current_time)? {
                return Ok(id);
            }
        }
        Err(PersistenceError::ConditionFailed(
            "domain replication queue watermark changed during enqueue".into(),
        ))
    }

    fn fence_queue_before_purge(&self, boundary: i64) -> Result<(), PersistenceError> {
        let session = self.driver.session();
        let mut advance = Statement::new(DOMAIN_QUEUE_ADVANCE_WATERMARK);
        advance.set_serial_consistency(Some(SerialConsistency::Serial));
        for _ in 0..QUEUE_CAS_ATTEMPTS {
            let watermark = self.queue_watermark()?;
            if watermark.is_some_and(|watermark| watermark >= boundary) {
                return Ok(());
            }
            let result = self
                .driver
                .run(session.query_unpaged(
                    advance.clone(),
                    (boundary, DOMAIN_REPLICATION_QUEUE_TYPE, watermark),
                ))
                .map_err(queue_write_error)?;
            if lwt_outcome(result).map_err(queue_write_error)?.applied {
                return Ok(());
            }
        }
        Err(PersistenceError::ConditionFailed(
            "domain replication queue watermark changed during purge".into(),
        ))
    }

    /// Read ordered domain queue rows after the supplied cursor.
    pub fn read_domain_replication_messages(
        &self,
        last_message_id: i64,
        max_count: i32,
    ) -> Result<Vec<crate::matching_domain_metadata::DomainReplicationQueueMessage>, String> {
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(
                DOMAIN_QUEUE_READ,
                (DOMAIN_REPLICATION_QUEUE_TYPE, last_message_id, max_count),
            ))
            .map_err(|error| error.to_string())?;
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        rows.rows::<(i64, Vec<u8>)>()
            .map_err(|error| error.to_string())?
            .map(|row| {
                let (id, payload) = row.map_err(|error| error.to_string())?;
                Ok(crate::matching_domain_metadata::DomainReplicationQueueMessage { id, payload })
            })
            .collect()
    }

    pub fn read_domain_replication_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        max_count: i32,
    ) -> Result<Vec<crate::matching_domain_metadata::DomainReplicationDlqMessage>, String> {
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(
                DOMAIN_DLQ_READ,
                (
                    DOMAIN_REPLICATION_DLQ_TYPE,
                    first_message_id,
                    last_message_id,
                    max_count,
                ),
            ))
            .map_err(|error| error.to_string())?;
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        rows.rows::<(i64, Vec<u8>)>()
            .map_err(|error| error.to_string())?
            .map(|row| {
                let (id, payload) = row.map_err(|error| error.to_string())?;
                Ok(crate::matching_domain_metadata::DomainReplicationDlqMessage { id, payload })
            })
            .collect()
    }

    /// Go `SelectMessagesBetween`: native Cassandra paging (page size plus the
    /// driver page state as the opaque token), no `LIMIT`.
    pub fn read_domain_replication_dlq_page(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: usize,
        page_token: &[u8],
    ) -> Result<
        (
            Vec<crate::matching_domain_metadata::DomainReplicationDlqMessage>,
            Vec<u8>,
        ),
        String,
    > {
        let page_size = i32::try_from(page_size).map_err(|error| error.to_string())?;
        let mut statement = Statement::new(DOMAIN_DLQ_READ_PAGED);
        statement.set_page_size(page_size);
        let paging_state = domain_dlq_paging_state(page_token);
        let session = self.driver.session();
        let (result, paging_response) = self
            .driver
            .run(session.query_single_page(
                statement,
                (
                    DOMAIN_REPLICATION_DLQ_TYPE,
                    first_message_id,
                    last_message_id,
                ),
                paging_state,
            ))
            .map_err(|error| error.to_string())?;
        let next = domain_dlq_next_page_token(paging_response);
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        let messages = rows
            .rows::<(i64, Vec<u8>)>()
            .map_err(|error| error.to_string())?
            .map(|row| {
                let (id, payload) = row.map_err(|error| error.to_string())?;
                Ok(crate::matching_domain_metadata::DomainReplicationDlqMessage { id, payload })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok((messages, next))
    }

    pub fn delete_domain_replication_dlq_range(
        &self,
        first_message_id: i64,
        last_message_id: i64,
    ) -> Result<(), String> {
        let session = self.driver.session();
        self.driver
            .run(session.query_unpaged(
                "DELETE FROM queue WHERE queue_type=? AND message_id>? AND message_id<=?",
                (
                    DOMAIN_REPLICATION_DLQ_TYPE,
                    first_message_id,
                    last_message_id,
                ),
            ))
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub fn domain_replication_dlq_size(&self) -> Result<i64, String> {
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(
                "SELECT COUNT(*) FROM queue WHERE queue_type=?",
                (DOMAIN_REPLICATION_DLQ_TYPE,),
            ))
            .map_err(|error| error.to_string())?;
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        rows.maybe_first_row::<(i64,)>()
            .map_err(|error| error.to_string())?
            .map(|(size,)| size)
            .ok_or_else(|| "Cassandra domain replication DLQ count returned no row".to_string())
    }

    /// Persist a monotonic consumer ack using the queue metadata version CAS.
    pub fn update_domain_replication_ack_level(
        &self,
        cluster_name: String,
        message_id: i64,
    ) -> Result<(), String> {
        self.update_queue_ack_level(DOMAIN_REPLICATION_QUEUE_TYPE, cluster_name, message_id)
    }

    pub fn update_domain_replication_dlq_ack_level(
        &self,
        cluster_name: String,
        message_id: i64,
    ) -> Result<(), String> {
        self.update_queue_ack_level(DOMAIN_REPLICATION_DLQ_TYPE, cluster_name, message_id)
    }

    fn update_queue_ack_level(
        &self,
        queue_type: i32,
        cluster_name: String,
        message_id: i64,
    ) -> Result<(), String> {
        use std::collections::HashMap;
        let session = self.driver.session();
        let select = || {
            self.driver
                .run(session.query_unpaged(DOMAIN_QUEUE_METADATA_SELECT, (queue_type,)))
                .map_err(|error| error.to_string())
        };
        let result = select()?;
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        let current = rows
            .maybe_first_row::<(Option<HashMap<String, i64>>, i64)>()
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "Cassandra domain replication queue metadata is missing".to_string())?;
        let (levels, version) = current;
        let mut levels = levels.unwrap_or_default();
        if levels
            .get(&cluster_name)
            .is_some_and(|old| *old >= message_id)
        {
            return Ok(());
        }
        levels.insert(cluster_name, message_id);
        let result = self
            .driver
            .run(session.query_unpaged(
                DOMAIN_QUEUE_METADATA_UPDATE,
                (levels, version + 1, Utc::now(), queue_type, version),
            ))
            .map_err(|error| error.to_string())?;
        let applied = lwt_outcome(result)
            .map_err(|error| error.to_string())?
            .applied;
        if applied {
            Ok(())
        } else {
            Err("concurrent domain replication queue ack update".into())
        }
    }

    pub fn get_domain_replication_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        self.get_queue_ack_levels(DOMAIN_REPLICATION_QUEUE_TYPE)
            .map_err(queue_write_error_text)
    }

    pub fn get_domain_replication_dlq_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        self.get_queue_ack_levels(DOMAIN_REPLICATION_DLQ_TYPE)
            .map_err(queue_write_error_text)
    }

    fn get_queue_ack_levels(
        &self,
        queue_type: i32,
    ) -> Result<std::collections::HashMap<String, i64>, PersistenceError> {
        use std::collections::HashMap;
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(DOMAIN_QUEUE_METADATA_SELECT, (queue_type,)))
            .map_err(queue_write_error)?;
        let rows = result.into_rows_result().map_err(queue_write_error)?;
        Ok(rows
            .maybe_first_row::<(Option<HashMap<String, i64>>, i64)>()
            .map_err(queue_write_error)?
            .and_then(|(levels, _)| levels)
            .unwrap_or_default())
    }

    fn serialize<T: ToThrift + ?Sized>(
        value: &T,
        encoding: BlobEncoding,
    ) -> Result<Vec<u8>, String> {
        let mut writer = Writer::new();
        write_struct(&mut writer, &value.to_thrift());
        Self::finish_blob(writer.into_bytes(), encoding)
    }

    /// Go `ThriftRWEncoder.Encode` prefixes the payload with version byte
    /// 0x59 before the optional snappy wrapper compresses it.
    fn finish_blob(payload: Vec<u8>, encoding: BlobEncoding) -> Result<Vec<u8>, String> {
        let mut versioned = Vec::with_capacity(payload.len() + 1);
        versioned.push(0x59);
        versioned.extend_from_slice(&payload);
        encoding
            .encode(&versioned)
            .map_err(|error| error.to_string())
    }

    fn domain_udt(metadata: &MatchingDomainMetadata) -> Result<CassandraDomainUdt, String> {
        Ok(CassandraDomainUdt {
            id: Uuid::parse_str(&metadata.info.uuid).map_err(|error| error.to_string())?,
            name: metadata.info.name.clone(),
            status: metadata.status_raw,
            description: Some(metadata.info.description.clone()),
            data: metadata.info.data.clone(),
            owner_email: Some(metadata.info.owner_email.clone()),
        })
    }

    fn config_udt(
        &self,
        metadata: &MatchingDomainMetadata,
    ) -> Result<CassandraDomainConfigUdt, String> {
        if let Some(error) = &metadata.config_decode_error {
            return Err(error.clone());
        }
        let encoding = BlobEncoding::parse(&(self.serialization_encoding)())
            .map_err(|error| error.to_string())?;
        let blob = |value: Option<&dyn ToThrift>, encoding: BlobEncoding| {
            value
                .map(|value| Self::serialize(value, encoding))
                .transpose()
        };
        let bad_binaries = metadata
            .decoded_bad_binaries
            .as_ref()
            .map(|value| value as &dyn ToThrift);
        let isolation_groups = metadata
            .decoded_isolation_groups
            .as_ref()
            .map(|value| value as &dyn ToThrift);
        let async_config = metadata
            .decoded_async_workflow_config
            .as_ref()
            .map(|value| value as &dyn ToThrift);
        Ok(CassandraDomainConfigUdt {
            retention: metadata
                .configuration
                .workflow_execution_retention_period_in_days,
            emit_metric: metadata.configuration.emit_metric,
            archival_bucket: Some(metadata.archival_bucket.clone()),
            archival_status: Some(metadata.archival_status_raw as i32),
            history_archival_status: Some(metadata.history_archival_status_raw as i32),
            history_archival_uri: Some(metadata.configuration.history_archival_uri.clone()),
            visibility_archival_status: Some(metadata.visibility_archival_status_raw as i32),
            visibility_archival_uri: Some(metadata.configuration.visibility_archival_uri.clone()),
            bad_binaries: blob(bad_binaries, encoding)?,
            bad_binaries_encoding: metadata
                .decoded_bad_binaries
                .as_ref()
                .map(|_| encoding.as_str().to_string().into()),
            isolation_groups: blob(isolation_groups, encoding)?,
            isolation_groups_encoding: metadata
                .decoded_isolation_groups
                .as_ref()
                .map(|_| encoding.as_str().to_owned()),
            async_workflow_config: blob(async_config, encoding)?,
            async_workflow_config_encoding: metadata
                .decoded_async_workflow_config
                .as_ref()
                .map(|_| encoding.as_str().to_owned()),
        })
    }

    fn replication_udt(
        metadata: &MatchingDomainMetadata,
    ) -> Result<CassandraDomainReplicationConfigUdt, String> {
        let active = metadata.replication.active_clusters.as_ref();
        let encoding = BlobEncoding::ThriftRWSnappy;
        Ok(CassandraDomainReplicationConfigUdt {
            active_cluster_name: Some(metadata.replication.active_cluster_name.clone()),
            clusters: Some(
                metadata
                    .replication
                    .clusters
                    .iter()
                    .map(|cluster| CassandraClusterReplicationConfigUdt {
                        cluster_name: Some(cluster.cluster_name.clone()),
                    })
                    .collect(),
            ),
            active_clusters_config: active
                .map(|value| Self::serialize(value, encoding))
                .transpose()?,
            active_clusters_config_encoding: active.map(|_| encoding.as_str().to_owned()),
        })
    }

    fn bound_domain(metadata: &MatchingDomainMetadata) -> Result<CassandraDomainUdt, String> {
        Self::domain_udt(metadata)
    }

    fn mutation_values(
        &self,
        metadata: &MatchingDomainMetadata,
    ) -> Result<
        (
            CassandraDomainUdt,
            CassandraDomainConfigUdt,
            CassandraDomainReplicationConfigUdt,
        ),
        String,
    > {
        Ok((
            Self::domain_udt(metadata)?,
            self.config_udt(metadata)?,
            Self::replication_udt(metadata)?,
        ))
    }

    fn lwt(&self, query: &str, values: BoundValues) -> Result<bool, String> {
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged(query, &values))
            .map_err(|e| e.to_string())?;
        let rows = result.into_rows_result().map_err(|e| e.to_string())?;
        rows.maybe_first_row::<(bool,)>()
            .map_err(|e| e.to_string())?
            .map(|(applied,)| applied)
            .ok_or_else(|| "Cassandra LWT returned no result row".to_string())
    }

    fn batch_lwt(&self, queries: &[&str], values: Vec<BoundValues>) -> Result<bool, String> {
        let mut batch = Batch::new(BatchType::Logged);
        for query in queries {
            batch.append_statement(Statement::new(*query));
        }
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.batch(&batch, values))
            .map_err(|e| e.to_string())?;
        let rows = result.into_rows_result().map_err(|e| e.to_string())?;
        rows.maybe_first_row::<(bool,)>()
            .map_err(|e| e.to_string())?
            .map(|(applied,)| applied)
            .ok_or_else(|| "Cassandra conditional batch returned no result row".to_string())
    }

    fn update_values(
        &self,
        metadata: &MatchingDomainMetadata,
        expected: i64,
    ) -> Result<BoundValues, String> {
        let (domain, config, replication) = self.mutation_values(metadata)?;
        Ok(vec![
            bound(domain),
            bound(config),
            bound(replication),
            bound(metadata.config_version),
            bound(metadata.failover_version),
            bound(metadata.failover_notification_version),
            bound(metadata.previous_failover_version),
            bound(metadata.failover_end_time_nanos.unwrap_or(0)),
            bound(metadata.last_updated_time_nanos),
            bound(expected),
            bound(DOMAIN_PARTITION),
            bound(metadata.info.name.clone()),
        ])
    }

    fn metadata_cas_values(expected: i64) -> BoundValues {
        let current = (expected > 0).then_some(expected);
        let next = if expected > 0 { expected + 1 } else { 1 };
        vec![
            bound(next),
            bound(DOMAIN_PARTITION),
            bound(DOMAIN_METADATA_NAME),
            bound(current),
        ]
    }
}

impl DomainMetadataPersistence for CassandraDomainMetadataPersistence {
    fn supports_domain_audit_log(&self) -> bool {
        true
    }

    fn create_domain_audit_log(
        &self,
        log: &DomainAuditLog,
        ttl_seconds: i32,
    ) -> Result<(), String> {
        let domain_id = Uuid::parse_str(&log.domain_id).map_err(|error| error.to_string())?;
        let event_id = Uuid::parse_str(&log.event_id).map_err(|error| error.to_string())?;
        let values = vec![
            bound(domain_id),
            bound(event_id),
            bound(log.state_before.data.clone()),
            bound(log.state_before.encoding.clone()),
            bound(log.state_after.data.clone()),
            bound(log.state_after.encoding.clone()),
            bound(log.operation_type),
            bound(DateTime::<Utc>::from_timestamp_nanos(
                log.created_time_nanos,
            )),
            bound(DateTime::<Utc>::from_timestamp_nanos(
                log.last_updated_time_nanos,
            )),
            bound(log.identity.clone()),
            bound(log.identity_type.clone()),
            bound(log.comment.clone()),
            bound(ttl_seconds),
        ];
        let session = self.driver.session();
        self.driver
            .run(session.query_unpaged(INSERT_DOMAIN_AUDIT_LOG, &values))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn get_domain_audit_logs(
        &self,
        domain_id: &str,
        operation_type: i32,
        page_size: usize,
        page_token: Option<&[u8]>,
    ) -> Result<DomainAuditLogPage, String> {
        let id = Uuid::parse_str(domain_id).map_err(|error| error.to_string())?;
        let mut query = Statement::new(SELECT_DOMAIN_AUDIT_LOGS);
        if page_size > 0 {
            query.set_page_size(i32::try_from(page_size).map_err(|error| error.to_string())?);
        }
        let paging_state = page_token
            .map(|token| PagingState::new_from_raw_bytes(token.to_vec()))
            .unwrap_or_else(PagingState::start);
        let session = self.driver.session();
        let (result, paging_response) = self
            .driver
            .run(session.query_single_page(
                query,
                (id, operation_type, DateTime::<Utc>::UNIX_EPOCH, Utc::now()),
                paging_state,
            ))
            .map_err(|error| error.to_string())?;
        let rows = result
            .into_rows_result()
            .map_err(|error| error.to_string())?;
        let rows = rows
            .rows::<(
                Uuid,
                Option<Vec<u8>>,
                Option<String>,
                Option<Vec<u8>>,
                Option<String>,
                DateTime<Utc>,
                DateTime<Utc>,
                Option<String>,
                Option<String>,
                Option<String>,
            )>()
            .map_err(|error| error.to_string())?;
        let blob = |data: Option<Vec<u8>>, encoding: Option<String>| GoDomainBlob {
            data: data.unwrap_or_default(),
            encoding: encoding.unwrap_or_default(),
        };
        let nanos = |time: DateTime<Utc>| {
            time.timestamp_nanos_opt()
                .ok_or_else(|| "domain audit timestamp out of range".to_string())
        };
        let logs = rows
            .map(|row| {
                let (
                    event,
                    before,
                    before_encoding,
                    after,
                    after_encoding,
                    created,
                    updated,
                    identity,
                    identity_type,
                    comment,
                ) = row.map_err(|error| error.to_string())?;
                Ok(DomainAuditLog {
                    event_id: event.to_string(),
                    domain_id: id.to_string(),
                    operation_type,
                    created_time_nanos: nanos(created)?,
                    last_updated_time_nanos: nanos(updated)?,
                    identity: identity.unwrap_or_default(),
                    identity_type: identity_type.unwrap_or_default(),
                    comment: comment.unwrap_or_default(),
                    state_before: blob(before, before_encoding),
                    state_after: blob(after, after_encoding),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let next_page_token = match paging_response.into_paging_control_flow() {
            std::ops::ControlFlow::Continue(state) => {
                state.as_bytes_slice().map(|bytes| bytes.to_vec())
            }
            std::ops::ControlFlow::Break(()) => None,
        };
        Ok(DomainAuditLogPage {
            logs,
            next_page_token,
        })
    }

    fn metadata_version(&self) -> Result<i64, String> {
        let session = self.driver.session();
        let result = self.driver.run(session.query_unpaged(
            "SELECT notification_version FROM domains_by_name_v2 WHERE domains_partition=? AND name=?",
            (DOMAIN_PARTITION, DOMAIN_METADATA_NAME),
        )).map_err(|e| e.to_string())?;
        let rows = result.into_rows_result().map_err(|e| e.to_string())?;
        Ok(rows
            .maybe_first_row::<(i64,)>()
            .map_err(|e| e.to_string())?
            .map(|(version,)| version)
            .unwrap_or(0))
    }

    fn get_domain(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, String> {
        self.metadata_reader
            .get_domain(name, id)
            .map_err(|error| error.to_string())
    }

    fn get_domain_typed(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, crate::matching_domain_metadata::DomainReadError> {
        self.metadata_reader
            .get_domain(name, id)
            .map_err(Into::into)
    }

    fn list_domains(
        &self,
        page_size: i32,
        page_token: Option<&[u8]>,
    ) -> Result<crate::matching_domain_metadata::MatchingDomainPage, String> {
        self.metadata_reader
            .list_domains(page_size, page_token)
            .map_err(|error| error.to_string())
    }

    fn create_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        _expected_version: i64,
    ) -> Result<(), String> {
        let domain = Self::bound_domain(metadata)?;
        let id = domain.id;
        if !self.lwt(
            CREATE_DOMAIN,
            vec![bound(id), bound(domain.name.clone()), bound(Utc::now())],
        )? {
            return Err(format!("domain {} already exists", metadata.info.name));
        }
        // Go inserts the legacy UUID row before reading the current singleton
        // version and opening its conditional batch.
        let expected_version = self.metadata_version()?;
        let (domain, config, replication) = self.mutation_values(metadata)?;
        let created = DateTime::<Utc>::from_timestamp_nanos(metadata.last_updated_time_nanos);
        let create_values = vec![
            bound(DOMAIN_PARTITION),
            bound(metadata.info.name.clone()),
            bound(domain),
            bound(config),
            bound(replication),
            bound(metadata.is_global_domain),
            bound(metadata.config_version),
            bound(metadata.failover_version),
            bound(metadata.failover_notification_version),
            bound(metadata.previous_failover_version),
            bound(metadata.failover_end_time_nanos.unwrap_or(0)),
            bound(metadata.last_updated_time_nanos),
            bound(expected_version),
            bound(created),
        ];
        if self.batch_lwt(
            &[CREATE_DOMAIN_V2, UPDATE_METADATA],
            vec![create_values, Self::metadata_cas_values(expected_version)],
        )? {
            Ok(())
        } else {
            let _ = self.delete_domain(&id.to_string());
            Err("domain metadata notification version changed during create".to_string())
        }
    }

    fn update_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        expected_version: i64,
    ) -> Result<(), String> {
        let update = self.update_values(metadata, expected_version)?;
        if self.batch_lwt(
            &[UPDATE_DOMAIN_V2, UPDATE_METADATA],
            vec![update, Self::metadata_cas_values(expected_version)],
        )? {
            Ok(())
        } else {
            Err("domain metadata notification version changed during update".to_string())
        }
    }

    fn delete_domain(&self, id: &str) -> Result<(), String> {
        let id = Uuid::parse_str(id).map_err(|e| e.to_string())?;
        let session = self.driver.session();
        let result = self
            .driver
            .run(session.query_unpaged("SELECT domain.name FROM domains WHERE id=?", (id,)))
            .map_err(|e| e.to_string())?;
        let rows = result.into_rows_result().map_err(|e| e.to_string())?;
        let Some(name) = rows
            .maybe_first_row::<(Option<String>,)>()
            .map_err(|e| e.to_string())?
            .and_then(|row| row.0)
        else {
            return Ok(());
        };
        self.driver
            .run(session.query_unpaged(
                "DELETE FROM domains_by_name_v2 WHERE domains_partition=? AND name=?",
                (DOMAIN_PARTITION, name),
            ))
            .map_err(|e| e.to_string())?;
        self.driver
            .run(session.query_unpaged("DELETE FROM domains WHERE id=?", (id,)))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn enqueue_domain_replication_message(&self, payload: Vec<u8>) -> Result<i64, String> {
        CassandraDomainMetadataPersistence::enqueue_domain_replication_message(self, payload)
    }

    fn enqueue_domain_replication_dlq_message(&self, payload: Vec<u8>) -> Result<i64, String> {
        CassandraDomainMetadataPersistence::enqueue_domain_replication_dlq_message(self, payload)
    }

    fn enqueue_domain_replication_dlq_message_typed(
        &self,
        payload: Vec<u8>,
    ) -> Result<i64, PersistenceError> {
        self.enqueue_queue_message(DOMAIN_REPLICATION_DLQ_TYPE, payload, true)
    }

    fn read_domain_replication_messages(
        &self,
        last_message_id: i64,
        max_count: usize,
    ) -> Result<Vec<crate::matching_domain_metadata::DomainReplicationQueueMessage>, String> {
        let max_count = i32::try_from(max_count).map_err(|error| error.to_string())?;
        CassandraDomainMetadataPersistence::read_domain_replication_messages(
            self,
            last_message_id,
            max_count,
        )
    }

    fn read_domain_replication_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        max_count: usize,
    ) -> Result<Vec<crate::matching_domain_metadata::DomainReplicationDlqMessage>, String> {
        let max_count = i32::try_from(max_count).map_err(|error| error.to_string())?;
        CassandraDomainMetadataPersistence::read_domain_replication_dlq(
            self,
            first_message_id,
            last_message_id,
            max_count,
        )
    }

    fn read_domain_replication_dlq_page(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: usize,
        page_token: &[u8],
    ) -> Result<
        (
            Vec<crate::matching_domain_metadata::DomainReplicationDlqMessage>,
            Vec<u8>,
        ),
        String,
    > {
        CassandraDomainMetadataPersistence::read_domain_replication_dlq_page(
            self,
            first_message_id,
            last_message_id,
            page_size,
            page_token,
        )
    }

    fn delete_domain_replication_dlq_range(
        &self,
        first_message_id: i64,
        last_message_id: i64,
    ) -> Result<(), String> {
        CassandraDomainMetadataPersistence::delete_domain_replication_dlq_range(
            self,
            first_message_id,
            last_message_id,
        )
    }

    fn domain_replication_dlq_size(&self) -> Result<i64, String> {
        CassandraDomainMetadataPersistence::domain_replication_dlq_size(self)
    }

    fn get_domain_replication_dlq_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        CassandraDomainMetadataPersistence::get_domain_replication_dlq_ack_levels(self)
    }

    fn update_domain_replication_dlq_ack_level(
        &self,
        cluster_name: String,
        message_id: i64,
    ) -> Result<(), String> {
        CassandraDomainMetadataPersistence::update_domain_replication_dlq_ack_level(
            self,
            cluster_name,
            message_id,
        )
    }

    fn delete_domain_replication_messages_before(&self, message_id: i64) -> Result<(), String> {
        self.delete_domain_replication_messages_before_typed(message_id)
            .map_err(queue_write_error_text)
    }

    fn delete_domain_replication_messages_before_typed(
        &self,
        message_id: i64,
    ) -> Result<(), PersistenceError> {
        if !self.fence_queue {
            return Err(PersistenceError::Internal(
                "Cassandra domain replication purge requires fenced writers".into(),
            ));
        }
        self.fence_queue_before_purge(message_id)?;

        let executor = ScyllaExecutor::new(self.driver.clone());
        let values = || vec![bound(DOMAIN_REPLICATION_QUEUE_TYPE), bound(message_id)];
        if !(self.all_consistency_delete)() {
            return executor
                .exec(&CqlStatement::new(DOMAIN_QUEUE_DELETE_BEFORE), values())
                .map_err(queue_execution_error);
        }
        let all = CqlStatement::with_consistency(DOMAIN_QUEUE_DELETE_BEFORE, Consistency::All);
        match executor.exec(&all, values()) {
            Err(error) if error.is_unavailable() => {
                eprintln!("Cassandra domain replication queue ALL delete unavailable: {error}");
                let fallback = CqlStatement::with_consistency(
                    DOMAIN_QUEUE_DELETE_BEFORE,
                    Consistency::LocalQuorum,
                );
                executor.exec(&fallback, values())
            }
            result => result,
        }
        .map_err(queue_execution_error)
    }

    fn get_domain_replication_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        CassandraDomainMetadataPersistence::get_domain_replication_ack_levels(self)
    }

    fn get_domain_replication_ack_levels_typed(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, PersistenceError> {
        self.get_queue_ack_levels(DOMAIN_REPLICATION_QUEUE_TYPE)
    }

    fn update_domain_replication_ack_level(
        &self,
        cluster_name: String,
        message_id: i64,
    ) -> Result<(), String> {
        CassandraDomainMetadataPersistence::update_domain_replication_ack_level(
            self,
            cluster_name,
            message_id,
        )
    }
}

fn domain_dlq_paging_state(page_token: &[u8]) -> PagingState {
    if page_token.is_empty() {
        PagingState::start()
    } else {
        PagingState::new_from_raw_bytes(page_token.to_vec())
    }
}

fn domain_dlq_next_page_token(paging_response: PagingStateResponse) -> Vec<u8> {
    match paging_response.into_paging_control_flow() {
        std::ops::ControlFlow::Continue(state) => state
            .as_bytes_slice()
            .map(|b| b.to_vec())
            .unwrap_or_default(),
        std::ops::ControlFlow::Break(()) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_api::types::{DomainConfiguration, DomainInfo, DomainReplicationConfiguration};

    #[test]
    #[ignore = "requires the isolated Cassandra Worker purge gate keyspace"]
    fn fenced_queue_reallocates_delayed_writer_after_purge() {
        let keyspace = std::env::var("CADENCE_FENCED_QUEUE_TEST_KEYSPACE").unwrap();
        let writer = |fence| {
            let config = crate::cassandra::CassandraSessionConfig::from_parts(
                ["127.0.0.1".to_owned()],
                9042,
                "",
                "",
                &keyspace,
            )
            .unwrap();
            let driver = Arc::new(CassandraBlockingSession::connect(&config).unwrap());
            CassandraDomainMetadataPersistence::new(
                driver,
                Arc::new(|| "thriftrw".into()),
                "cluster1",
            )
            .with_queue_settings(fence, Arc::new(|| true))
            .unwrap()
        };
        let delayed = writer(true);
        let active = writer(true);
        let legacy = writer(false);
        let now = Utc::now();
        assert_eq!(
            active.enqueue_domain_replication_message(vec![10]).unwrap(),
            0
        );
        let (watermark, stale_id) = delayed.fenced_queue_candidate(now).unwrap();
        assert_eq!((watermark, stale_id), (Some(0), 1));

        for id in 1..=2 {
            assert_eq!(
                active.enqueue_domain_replication_message(vec![11]).unwrap(),
                id
            );
        }
        assert_eq!(
            active
                .enqueue_domain_replication_dlq_message(vec![13])
                .unwrap(),
            0
        );
        active
            .update_domain_replication_ack_level("standby".into(), 2)
            .unwrap();
        assert!(legacy.delete_domain_replication_messages_before(2).is_err());
        assert_eq!(
            active
                .read_domain_replication_messages(-1, 10)
                .unwrap()
                .len(),
            3
        );
        active.delete_domain_replication_messages_before(2).unwrap();

        let rows = active.read_domain_replication_messages(-1, 10).unwrap();
        assert!(rows.into_iter().map(|row| row.id).eq([2]));
        assert_eq!(active.domain_replication_dlq_size().unwrap(), 1);
        assert!(!delayed
            .try_enqueue_fenced(watermark, stale_id, &[12], now)
            .unwrap());
        assert_eq!(
            delayed
                .enqueue_domain_replication_message(vec![12])
                .unwrap(),
            3
        );
        let rows = active.read_domain_replication_messages(2, 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, 3);
        assert_eq!(rows[0].payload, [12]);
        assert_eq!(
            active.get_domain_replication_ack_levels().unwrap()["standby"],
            2
        );

        // An ack above the current tail can remove every message. The static
        // watermark remains, and the next insert still advances past the ack.
        let (watermark, stale_id) = delayed.fenced_queue_candidate(now).unwrap();
        active
            .update_domain_replication_ack_level("standby".into(), 9)
            .unwrap();
        active.delete_domain_replication_messages_before(9).unwrap();
        assert_eq!(active.queue_watermark().unwrap(), Some(9));
        assert!(active
            .read_domain_replication_messages(-1, 10)
            .unwrap()
            .is_empty());
        assert!(!delayed
            .try_enqueue_fenced(watermark, stale_id, &[14], now)
            .unwrap());
        assert_eq!(
            delayed
                .enqueue_domain_replication_message(vec![14])
                .unwrap(),
            10
        );
        println!("delayed writes rejected after purge, retried IDs 3 and 10 visible");
    }

    #[test]
    fn dlq_next_page_token_round_trips_opaque_cassandra_bytes() {
        let raw_token = [0x00, 0xff, 0x21, 0x00];
        let response = PagingStateResponse::new_from_raw_bytes(Some(&raw_token));
        let token = domain_dlq_next_page_token(response);
        assert_eq!(token, raw_token);
        let resumed = domain_dlq_paging_state(&token);
        assert_eq!(
            resumed.as_bytes_slice().map(AsRef::as_ref),
            Some(raw_token.as_slice())
        );
    }

    #[test]
    fn dlq_final_page_returns_an_empty_token() {
        let token = domain_dlq_next_page_token(PagingStateResponse::NoMorePages);
        assert!(token.is_empty());
        assert!(domain_dlq_paging_state(&token).as_bytes_slice().is_none());
    }

    #[test]
    fn domain_blobs_carry_go_thriftrw_version_preamble() {
        type P = CassandraDomainMetadataPersistence;
        let plain = P::finish_blob(vec![0x0c, 0x00], BlobEncoding::ThriftRW).expect("plain");
        assert_eq!(plain, vec![0x59, 0x0c, 0x00]);
        let snappy =
            P::finish_blob(vec![0x0c, 0x00], BlobEncoding::ThriftRWSnappy).expect("snappy");
        let raw = snap::raw::Decoder::new()
            .decompress_vec(&snappy)
            .expect("decompress");
        assert_eq!(raw, vec![0x59, 0x0c, 0x00]);
    }

    #[test]
    fn cql_statements_keep_go_table_names_and_metadata_cas() {
        assert!(CREATE_DOMAIN.contains("INSERT INTO domains "));
        assert!(CREATE_DOMAIN_V2.contains("IF NOT EXISTS"));
        assert!(UPDATE_METADATA.contains("IF notification_version=?"));
        let _fixture = (
            DomainInfo::default(),
            DomainConfiguration::default(),
            DomainReplicationConfiguration::default(),
        );
    }
}
