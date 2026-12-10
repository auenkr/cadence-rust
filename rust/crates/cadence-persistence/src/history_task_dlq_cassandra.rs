//! Cassandra's per-domain History task DLQ (Go history_task_dlq{,_ack_level}).
#[cfg(feature = "cassandra")]
use std::ops::ControlFlow;
#[cfg(feature = "cassandra")]
use std::sync::Arc;

#[cfg(feature = "cassandra")]
use scylla::response::{PagingState, PagingStateResponse};
#[cfg(feature = "cassandra")]
use scylla::serialize::row::SerializeRow;
#[cfg(feature = "cassandra")]
use scylla::statement::Statement;
#[cfg(feature = "cassandra")]
use scylla::value::{CqlTimestamp, CqlValue};

#[cfg(feature = "cassandra")]
use crate::cassandra::CassandraBlockingSession;
use crate::history_contract::DataBlob;
#[cfg(feature = "cassandra")]
use crate::history_contract::PersistenceError;
#[cfg(feature = "cassandra")]
use crate::history_execution_cassandra::internal;

#[cfg(feature = "cassandra")]
const INSERT_TASK: &str = "INSERT INTO history_task_dlq (
    shard_id, domain_id, cluster_attribute_scope, cluster_attribute_name,
    task_category, visibility_ts, task_id, workflow_id, run_id, version,
    task_payload, task_payload_encoding, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
#[cfg(feature = "cassandra")]
const SELECT_TASKS: &str = "SELECT visibility_ts, task_id, task_payload, task_payload_encoding
    FROM history_task_dlq WHERE shard_id = ? AND domain_id = ?
    AND cluster_attribute_scope = ? AND cluster_attribute_name = ? AND task_category = ?
    AND (visibility_ts, task_id) >= (?, ?) AND (visibility_ts, task_id) < (?, ?)";
#[cfg(feature = "cassandra")]
const DELETE_TASKS: &str = "DELETE FROM history_task_dlq WHERE shard_id = ? AND domain_id = ?
    AND cluster_attribute_scope = ? AND cluster_attribute_name = ? AND task_category = ?
    AND (visibility_ts, task_id) < (?, ?)";
#[cfg(feature = "cassandra")]
const SELECT_ACKS: &str = "SELECT domain_id, cluster_attribute_scope, cluster_attribute_name,
    task_category, ack_level_visibility_ts, ack_level_task_id
    FROM history_task_dlq_ack_level WHERE shard_id = ?";
#[cfg(feature = "cassandra")]
const UPSERT_ACK: &str = "INSERT INTO history_task_dlq_ack_level (
    shard_id, domain_id, cluster_attribute_scope, cluster_attribute_name, task_category,
    ack_level_visibility_ts, ack_level_task_id, last_updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

#[cfg(feature = "cassandra")]
type Result<T> = std::result::Result<T, PersistenceError>;

/// Go's zero time is sent by gocql as an empty timestamp, distinct from epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DlqKey {
    /// `None` represents Go's zero time, which has no Unix nanoseconds representation.
    pub scheduled_nanos: Option<i64>,
    pub task_id: i64,
}

impl DlqKey {
    pub const MINIMUM: Self = Self {
        scheduled_nanos: None,
        task_id: 0,
    };

    #[cfg(feature = "cassandra")]
    fn timestamp(self) -> CqlValue {
        match self.scheduled_nanos {
            Some(nanos) => CqlValue::Timestamp(CqlTimestamp(nanos.div_euclid(1_000_000))),
            None => CqlValue::Empty,
        }
    }

    #[cfg(feature = "cassandra")]
    fn from_timestamp(timestamp: CqlValue, task_id: i64) -> Result<Self> {
        let scheduled_nanos = match timestamp {
            CqlValue::Empty => None,
            CqlValue::Timestamp(CqlTimestamp(ms)) => {
                Some(ms.checked_mul(1_000_000).ok_or_else(|| {
                    PersistenceError::Internal(format!("History task DLQ timestamp overflow: {ms}"))
                })?)
            }
            other => {
                return Err(PersistenceError::Internal(format!(
                    "Unexpected History task DLQ timestamp: {other:?}"
                )));
            }
        };
        Ok(Self {
            scheduled_nanos,
            task_id,
        })
    }
}

#[derive(Clone, Copy)]
pub struct DlqPartition<'a> {
    pub shard_id: i32,
    pub domain_id: &'a str,
    pub scope: &'a str,
    pub name: &'a str,
    pub category: i32,
}

pub struct DlqTask {
    pub key: DlqKey,
    pub payload: DataBlob,
}

pub struct DlqTaskWrite<'a> {
    pub task: DlqTask,
    pub workflow_id: &'a str,
    pub run_id: &'a str,
    pub version: i64,
}

pub struct DlqAck {
    pub domain_id: String,
    pub scope: String,
    pub name: String,
    pub category: i32,
    pub key: DlqKey,
}

#[cfg(feature = "cassandra")]
#[derive(Clone)]
pub struct CassandraHistoryTaskDlqStore {
    driver: Arc<CassandraBlockingSession>,
}

#[cfg(feature = "cassandra")]
impl CassandraHistoryTaskDlqStore {
    pub fn new(driver: Arc<CassandraBlockingSession>) -> Self {
        Self { driver }
    }

    pub async fn insert_task(&self, p: DlqPartition<'_>, row: DlqTaskWrite<'_>) -> Result<()> {
        self.write(
            INSERT_TASK,
            (
                p.shard_id,
                p.domain_id,
                p.scope,
                p.name,
                p.category,
                row.task.key.timestamp(),
                row.task.key.task_id,
                row.workflow_id,
                row.run_id,
                row.version,
                row.task.payload.data,
                row.task.payload.encoding,
                now(),
            ),
        )
        .await
    }

    pub async fn read_tasks(
        &self,
        p: DlqPartition<'_>,
        min: DlqKey,
        max: DlqKey,
        page_size: i32,
        token: &[u8],
    ) -> Result<(Vec<DlqTask>, Vec<u8>)> {
        let mut statement = Statement::new(SELECT_TASKS);
        if page_size > 0 {
            statement.set_page_size(page_size);
        }
        let (result, response) = self
            .driver
            .session()
            .query_single_page(
                statement,
                (
                    p.shard_id,
                    p.domain_id,
                    p.scope,
                    p.name,
                    p.category,
                    min.timestamp(),
                    min.task_id,
                    max.timestamp(),
                    max.task_id,
                ),
                paging_state(token),
            )
            .await
            .map_err(internal)?;
        let rows = result.into_rows_result().map_err(internal)?;
        let mut tasks = Vec::new();
        for row in rows
            .rows::<(CqlValue, i64, Vec<u8>, String)>()
            .map_err(internal)?
        {
            let (timestamp, task_id, data, encoding) = row.map_err(internal)?;
            tasks.push(DlqTask {
                key: DlqKey::from_timestamp(timestamp, task_id)?,
                payload: DataBlob { data, encoding },
            });
        }
        Ok((tasks, next_page(response)))
    }

    pub async fn delete_tasks(&self, p: DlqPartition<'_>, max: DlqKey) -> Result<()> {
        self.write(
            DELETE_TASKS,
            (
                p.shard_id,
                p.domain_id,
                p.scope,
                p.name,
                p.category,
                max.timestamp(),
                max.task_id,
            ),
        )
        .await
    }

    pub async fn read_acks(
        &self,
        shard_id: i32,
        domain_id: &str,
        scope: &str,
        name: &str,
    ) -> Result<Vec<DlqAck>> {
        let session = self.driver.session();
        let mut query = SELECT_ACKS.to_owned();
        use crate::matching_cassandra_exec::{bound, BoundValues};
        let mut values: BoundValues = vec![bound(shard_id)];
        if !domain_id.is_empty() {
            query.push_str(" AND domain_id = ?");
            values.push(bound(domain_id.to_owned()));
            if !scope.is_empty() && !name.is_empty() {
                query.push_str(" AND cluster_attribute_scope = ? AND cluster_attribute_name = ?");
                values.extend([bound(scope.to_owned()), bound(name.to_owned())]);
            }
        }
        let mut acks = Vec::new();
        let mut paging = PagingState::start();
        loop {
            let (result, response) = session
                .query_single_page(query.as_str(), &values, paging)
                .await
                .map_err(internal)?;
            let rows = result.into_rows_result().map_err(internal)?;
            for row in rows
                .rows::<(String, String, String, i32, CqlValue, i64)>()
                .map_err(internal)?
            {
                let (domain_id, scope, name, category, timestamp, task_id) =
                    row.map_err(internal)?;
                acks.push(DlqAck {
                    domain_id,
                    scope,
                    name,
                    category,
                    key: DlqKey::from_timestamp(timestamp, task_id)?,
                });
            }
            match response.into_paging_control_flow() {
                ControlFlow::Continue(state) => paging = state,
                ControlFlow::Break(()) => return Ok(acks),
            }
        }
    }

    pub async fn write_ack(
        &self,
        p: DlqPartition<'_>,
        key: DlqKey,
        if_not_exists: bool,
    ) -> Result<()> {
        let query = if if_not_exists {
            format!("{UPSERT_ACK} IF NOT EXISTS")
        } else {
            UPSERT_ACK.to_owned()
        };
        self.write(
            &query,
            (
                p.shard_id,
                p.domain_id,
                p.scope,
                p.name,
                p.category,
                key.timestamp(),
                key.task_id,
                now(),
            ),
        )
        .await
    }

    async fn write(&self, query: &str, values: impl SerializeRow) -> Result<()> {
        self.driver
            .session()
            .query_unpaged(query, values)
            .await
            .map_err(internal)?;
        Ok(())
    }
}

#[cfg(feature = "cassandra")]
fn now() -> CqlTimestamp {
    CqlTimestamp(chrono::Utc::now().timestamp_millis())
}

#[cfg(feature = "cassandra")]
fn paging_state(token: &[u8]) -> PagingState {
    if token.is_empty() {
        PagingState::start()
    } else {
        PagingState::new_from_raw_bytes(token.to_vec())
    }
}

#[cfg(feature = "cassandra")]
fn next_page(response: PagingStateResponse) -> Vec<u8> {
    match response.into_paging_control_flow() {
        ControlFlow::Continue(state) => state
            .as_bytes_slice()
            .map_or_else(Vec::new, |bytes| bytes.to_vec()),
        ControlFlow::Break(()) => Vec::new(),
    }
}
