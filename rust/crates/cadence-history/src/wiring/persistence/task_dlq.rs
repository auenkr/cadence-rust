//! Cassandra adapter for the per-domain History transfer and timer task DLQ.
use std::sync::Arc;

use async_trait::async_trait;
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use cadence_persistence::history_contract::{DataBlob, PersistenceError};
#[cfg(feature = "cassandra")]
use cadence_persistence::history_task_dlq_cassandra::CassandraHistoryTaskDlqStore;
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use cadence_persistence::history_task_dlq_cassandra::{
    DlqKey, DlqPartition, DlqTask, DlqTaskWrite,
};
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use cadence_persistence::rate_limited::{PersistenceLimiter, PERSISTENCE_LIMIT_EXCEEDED};
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use cadence_persistence::sqlblobs::{self, Encoding};

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::config_collection::Prop;
use crate::shard_context::{DlqAckLevelKey, ShardedDlqAckLevelCache};
use crate::task::deps::Result;
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::task::deps::{HistoryTaskCategory, HistoryTaskKey, PersistenceTask, TaskError, Time};
use crate::task::deps_exec::{CreateHistoryDLQAckLevelRequest, CreateHistoryDLQTaskRequest};
use crate::task::standby_task_util::TaskDLQWriter;
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::taskdlq::processor::{
    HistoryDLQAckLevel, HistoryDLQDeleteTasksRequest, HistoryDLQGetAckLevelsRequest,
    HistoryDLQGetTasksRequest, HistoryDLQGetTasksResponse, HistoryDLQUpdateAckLevelRequest,
    HistoryTaskDLQManager,
};
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::wiring::assembly::queue_exec::TaskInfoAdapter;
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::wiring::assembly::shard_factory::{to_pc_task, PcTask};
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
use crate::wiring::persistence::queues::SqlHistoryTask;

// Go's year-one zero time precedes every representable Unix nanosecond.
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
const ZERO_TIME: Time = Time(i64::MIN);

/// Cache successful ack initialization for the lifetime of the shard's queues.
pub(crate) struct ShardedTaskDlqWriter {
    writer: Arc<dyn TaskDLQWriter>,
    ack_levels: ShardedDlqAckLevelCache,
}

impl ShardedTaskDlqWriter {
    pub(crate) fn new(writer: Arc<dyn TaskDLQWriter>) -> Self {
        Self {
            writer,
            ack_levels: ShardedDlqAckLevelCache::new(),
        }
    }
}

#[async_trait]
impl TaskDLQWriter for ShardedTaskDlqWriter {
    async fn create_history_dlq_task(&self, req: CreateHistoryDLQTaskRequest) -> Result<()> {
        self.writer.create_history_dlq_task(req).await
    }

    async fn create_history_dlq_ack_level_if_not_exists(
        &self,
        req: CreateHistoryDLQAckLevelRequest,
    ) -> Result<()> {
        let key = DlqAckLevelKey {
            domain_id: req.domain_id.clone(),
            cluster_attribute_scope: req.cluster_attribute_scope.clone(),
            cluster_attribute_name: req.cluster_attribute_name.clone(),
            task_category_id: req.task_category.id(),
        };
        if self.ack_levels.contains(&key) {
            return Ok(());
        }
        self.writer
            .create_history_dlq_ack_level_if_not_exists(req)
            .await?;
        self.ack_levels.record(key);
        Ok(())
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
pub struct CassandraHistoryTaskDlqManager {
    store: HistoryTaskDlqStore,
    limiter: Option<Arc<PersistenceLimiter>>,
    encoding: Prop<String>,
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
enum HistoryTaskDlqStore {
    #[cfg(feature = "cassandra")]
    Cassandra(CassandraHistoryTaskDlqStore),
    #[cfg(feature = "mongodb")]
    Mongo(cadence_persistence::mongodb::MongoHistoryTaskDlqStore),
    #[cfg(feature = "dynamodb")]
    Dynamo(cadence_persistence::dynamodb::DynamoHistoryTaskDlqStore),
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
impl HistoryTaskDlqStore {
    async fn insert_task(
        &self,
        p: DlqPartition<'_>,
        row: DlqTaskWrite<'_>,
    ) -> std::result::Result<(), PersistenceError> {
        match self {
            #[cfg(feature = "cassandra")]
            Self::Cassandra(store) => store.insert_task(p, row).await,
            #[cfg(feature = "mongodb")]
            Self::Mongo(store) => store.insert_task(p, row).await,
            #[cfg(feature = "dynamodb")]
            Self::Dynamo(store) => store.insert_task(p, row).await,
        }
    }

    async fn read_tasks(
        &self,
        p: DlqPartition<'_>,
        min: DlqKey,
        max: DlqKey,
        size: i32,
        token: &[u8],
    ) -> std::result::Result<(Vec<DlqTask>, Vec<u8>), PersistenceError> {
        match self {
            #[cfg(feature = "cassandra")]
            Self::Cassandra(store) => store.read_tasks(p, min, max, size, token).await,
            #[cfg(feature = "mongodb")]
            Self::Mongo(store) => store.read_tasks(p, min, max, size, token).await,
            #[cfg(feature = "dynamodb")]
            Self::Dynamo(store) => store.read_tasks(p, min, max, size, token).await,
        }
    }

    async fn delete_tasks(
        &self,
        p: DlqPartition<'_>,
        max: DlqKey,
    ) -> std::result::Result<(), PersistenceError> {
        match self {
            #[cfg(feature = "cassandra")]
            Self::Cassandra(store) => store.delete_tasks(p, max).await,
            #[cfg(feature = "mongodb")]
            Self::Mongo(store) => store.delete_tasks(p, max).await,
            #[cfg(feature = "dynamodb")]
            Self::Dynamo(store) => store.delete_tasks(p, max).await,
        }
    }

    async fn read_acks(
        &self,
        shard: i32,
        domain: &str,
        scope: &str,
        name: &str,
    ) -> std::result::Result<
        Vec<cadence_persistence::history_task_dlq_cassandra::DlqAck>,
        PersistenceError,
    > {
        match self {
            #[cfg(feature = "cassandra")]
            Self::Cassandra(store) => store.read_acks(shard, domain, scope, name).await,
            #[cfg(feature = "mongodb")]
            Self::Mongo(store) => store.read_acks(shard, domain, scope, name).await,
            #[cfg(feature = "dynamodb")]
            Self::Dynamo(store) => store.read_acks(shard, domain, scope, name).await,
        }
    }

    async fn write_ack(
        &self,
        p: DlqPartition<'_>,
        key: DlqKey,
        if_not_exists: bool,
    ) -> std::result::Result<(), PersistenceError> {
        match self {
            #[cfg(feature = "cassandra")]
            Self::Cassandra(store) => store.write_ack(p, key, if_not_exists).await,
            #[cfg(feature = "mongodb")]
            Self::Mongo(store) => store.write_ack(p, key, if_not_exists).await,
            #[cfg(feature = "dynamodb")]
            Self::Dynamo(store) => store.write_ack(p, key, if_not_exists).await,
        }
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
impl CassandraHistoryTaskDlqManager {
    #[cfg(feature = "cassandra")]
    pub fn new(
        store: CassandraHistoryTaskDlqStore,
        limiter: Option<Arc<PersistenceLimiter>>,
        encoding: Prop<String>,
    ) -> Self {
        Self {
            store: HistoryTaskDlqStore::Cassandra(store),
            limiter,
            encoding,
        }
    }

    #[cfg(feature = "mongodb")]
    pub fn mongodb(
        store: cadence_persistence::mongodb::MongoHistoryTaskDlqStore,
        limiter: Option<Arc<PersistenceLimiter>>,
        encoding: Prop<String>,
    ) -> Self {
        Self {
            store: HistoryTaskDlqStore::Mongo(store),
            limiter,
            encoding,
        }
    }

    #[cfg(feature = "dynamodb")]
    pub fn dynamodb(
        store: cadence_persistence::dynamodb::DynamoHistoryTaskDlqStore,
        limiter: Option<Arc<PersistenceLimiter>>,
        encoding: Prop<String>,
    ) -> Self {
        Self {
            store: HistoryTaskDlqStore::Dynamo(store),
            limiter,
            encoding,
        }
    }

    fn allow(&self) -> Result<()> {
        if self
            .limiter
            .as_ref()
            .is_some_and(|limiter| !limiter.allow())
        {
            return Err(TaskError::ServiceBusy(PERSISTENCE_LIMIT_EXCEEDED.into()));
        }
        Ok(())
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
fn internal(error: impl std::fmt::Display) -> TaskError {
    TaskError::InternalService(error.to_string())
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
fn store_error(error: PersistenceError) -> TaskError {
    match error {
        PersistenceError::ServiceBusy(message) => TaskError::ServiceBusy(message),
        error => internal(error),
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
impl From<HistoryTaskKey> for DlqKey {
    fn from(key: HistoryTaskKey) -> Self {
        Self {
            scheduled_nanos: (key.scheduled_time != ZERO_TIME).then_some(key.scheduled_time.0),
            task_id: key.task_id,
        }
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
fn partition<'a>(
    shard_id: i32,
    domain_id: &'a str,
    scope: &'a str,
    name: &'a str,
    category: HistoryTaskCategory,
) -> Result<DlqPartition<'a>> {
    match category {
        HistoryTaskCategory::Transfer | HistoryTaskCategory::Timer => Ok(DlqPartition {
            shard_id,
            domain_id,
            scope,
            name,
            category: category.id(),
        }),
        _ => Err(internal(format!(
            "unsupported History task DLQ category {category:?}"
        ))),
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
fn encode_task(task: &dyn PersistenceTask, encoding: Encoding) -> Result<DataBlob> {
    use crate::task::deps::ptask_type::*;

    let value = match to_pc_task(task)? {
        PcTask::Transfer(mut task) => {
            // The pinned Go task serializer has no parent-close-policy task variant.
            if !matches!(
                task.task_type,
                0..=10
                    | TRANSFER_TASK_TYPE_ACQUIRE_SEMAPHORE
                    | TRANSFER_TASK_TYPE_RELEASE_SEMAPHORE
            ) {
                return Err(internal(format!(
                    "unknown transfer task type {}",
                    task.task_type
                )));
            }
            let has_target_domain = matches!(task.task_type, 0 | 1 | 3 | 4 | 5 | 10);
            let has_target_run = matches!(task.task_type, 3 | 5 | 10)
                && !matches!(
                    task.target_run_id.as_str(),
                    "" | "30000000-0000-f000-f000-000000000002"
                        | "30000000-2000-f000-f000-000000000000"
                );
            if !has_target_domain {
                task.target_domain_id.clone_from(&task.domain_id);
            }
            if !has_target_run {
                task.target_run_id.clone_from(&task.run_id);
            }
            if !matches!(task.task_type, 3 | 4 | 5 | 10) {
                task.target_workflow_id = "20000000-0000-f000-f000-000000000001".into();
            }
            if task.task_type != TRANSFER_TASK_TYPE_DECISION_TASK {
                task.original_task_list.clear();
                task.original_task_list_kind = 0;
            }
            let mut value = sqlblobs::transfer_task_to_struct(&task).map_err(internal)?;
            // The normal queue encoder requires target UUIDs. Go's DLQ serializer omits
            // optional target fields for tasks without a target.
            value.fields.retain(|(field, _)| match field {
                18 => has_target_domain,
                22 => has_target_run,
                34 => false,
                _ => true,
            });
            value
        }
        PcTask::Timer(mut task) => {
            if !matches!(task.task_type, 0..=TASK_TYPE_SEMAPHORE_ACQUIRE_TIMEOUT) {
                return Err(internal(format!(
                    "unknown timer task type {}",
                    task.task_type
                )));
            }
            if matches!(
                task.task_type,
                TASK_TYPE_WORKFLOW_TIMEOUT
                    | TASK_TYPE_DELETE_HISTORY_EVENT
                    | TASK_TYPE_WORKFLOW_BACKOFF_TIMER
            ) {
                task.event_id = crate::task::deps::EMPTY_EVENT_ID;
            }
            let mut value = sqlblobs::timer_task_to_struct(&task).map_err(internal)?;
            if !matches!(
                task.task_type,
                TASK_TYPE_DECISION_TIMEOUT
                    | TASK_TYPE_ACTIVITY_TIMEOUT
                    | TASK_TYPE_WORKFLOW_BACKOFF_TIMER
            ) {
                value.fields.retain(|(field, _)| *field != 18);
            }
            value
        }
    };
    Ok(DataBlob {
        data: encoding.encode(&value).map_err(internal)?,
        encoding: encoding.as_str().into(),
    })
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
fn decode_task(category: HistoryTaskCategory, task: DlqTask) -> Result<Arc<dyn PersistenceTask>> {
    let value = Encoding::parse(&task.payload.encoding)
        .and_then(|encoding| encoding.decode(&task.payload.data))
        .map_err(internal)?;
    let scheduled_nanos = task
        .key
        .scheduled_nanos
        .ok_or_else(|| internal("missing History task DLQ task timestamp"))?;
    let task = match category {
        HistoryTaskCategory::Transfer => {
            let mut transfer = sqlblobs::transfer_task_from_struct(&value).map_err(internal)?;
            transfer.task_id = task.key.task_id;
            transfer.visibility_time_unix_nanos = scheduled_nanos;
            SqlHistoryTask::from_transfer(transfer)
        }
        HistoryTaskCategory::Timer => {
            let mut timer = sqlblobs::timer_task_from_struct(&value).map_err(internal)?;
            timer.task_id = task.key.task_id;
            timer.visibility_timestamp_unix_nanos = scheduled_nanos;
            SqlHistoryTask::from_timer(timer)
        }
        _ => {
            return Err(internal(format!(
                "unsupported History task DLQ category {category:?}"
            )))
        }
    };
    let adapter = TaskInfoAdapter::new(Arc::new(task));
    if adapter.typed().is_none() {
        return Err(internal(format!(
            "unknown {category:?} DLQ task type {}",
            adapter.get_task_type()
        )));
    }
    Ok(adapter)
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
#[async_trait]
impl TaskDLQWriter for CassandraHistoryTaskDlqManager {
    async fn create_history_dlq_task(&self, req: CreateHistoryDLQTaskRequest) -> Result<()> {
        self.allow()?;
        let task = req.task.as_ref();
        let category = task.get_task_category();
        let partition = partition(
            req.shard_id,
            &req.domain_id,
            &req.cluster_attribute_scope,
            &req.cluster_attribute_name,
            category,
        )?;
        let key = if category.is_immediate() {
            HistoryTaskKey::new_immediate_task_key(task.get_task_id())
        } else {
            task.get_task_key()
        };
        let encoding = Encoding::parse(&(self.encoding)()).map_err(internal)?;
        self.store
            .insert_task(
                partition,
                DlqTaskWrite {
                    task: DlqTask {
                        key: key.into(),
                        payload: encode_task(task, encoding)?,
                    },
                    workflow_id: task.get_workflow_id(),
                    run_id: task.get_run_id(),
                    version: task.get_version(),
                },
            )
            .await
            .map_err(store_error)
    }

    async fn create_history_dlq_ack_level_if_not_exists(
        &self,
        req: CreateHistoryDLQAckLevelRequest,
    ) -> Result<()> {
        self.allow()?;
        let partition = partition(
            req.shard_id,
            &req.domain_id,
            &req.cluster_attribute_scope,
            &req.cluster_attribute_name,
            req.task_category,
        )?;
        self.store
            .write_ack(partition, DlqKey::MINIMUM, true)
            .await
            .map_err(store_error)
    }
}

#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "dynamodb"))]
#[async_trait]
impl HistoryTaskDLQManager for CassandraHistoryTaskDlqManager {
    async fn get_history_dlq_ack_levels(
        &self,
        req: HistoryDLQGetAckLevelsRequest,
    ) -> Result<Vec<HistoryDLQAckLevel>> {
        self.allow()?;
        let rows = self
            .store
            .read_acks(
                req.shard_id,
                &req.domain_id,
                &req.cluster_attribute_scope,
                &req.cluster_attribute_name,
            )
            .await
            .map_err(store_error)?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let task_category = match row.category {
                    1 => HistoryTaskCategory::Transfer,
                    2 => HistoryTaskCategory::Timer,
                    _ => return None,
                };
                Some(HistoryDLQAckLevel {
                    shard_id: req.shard_id,
                    domain_id: row.domain_id,
                    cluster_attribute_scope: row.scope,
                    cluster_attribute_name: row.name,
                    task_category,
                    ack_level_visibility_ts: row.key.scheduled_nanos.map_or(ZERO_TIME, Time),
                    ack_level_task_id: row.key.task_id,
                })
            })
            .collect())
    }

    async fn get_history_dlq_tasks(
        &self,
        req: HistoryDLQGetTasksRequest,
    ) -> Result<HistoryDLQGetTasksResponse> {
        self.allow()?;
        let partition = partition(
            req.shard_id,
            &req.domain_id,
            &req.cluster_attribute_scope,
            &req.cluster_attribute_name,
            req.task_category,
        )?;
        let (rows, next_page_token) = self
            .store
            .read_tasks(
                partition,
                req.inclusive_min_task_key.into(),
                req.exclusive_max_task_key.into(),
                req.page_size,
                &req.next_page_token,
            )
            .await
            .map_err(store_error)?;
        let page_size_bytes = rows.iter().map(|row| row.payload.data.len() as i64).sum();
        let tasks = rows
            .into_iter()
            .map(|row| decode_task(req.task_category, row))
            .collect::<Result<Vec<_>>>()?;
        Ok(HistoryDLQGetTasksResponse {
            tasks,
            page_size_bytes,
            next_page_token,
        })
    }

    async fn update_history_dlq_ack_level(
        &self,
        req: HistoryDLQUpdateAckLevelRequest,
    ) -> Result<()> {
        self.allow()?;
        let partition = partition(
            req.shard_id,
            &req.domain_id,
            &req.cluster_attribute_scope,
            &req.cluster_attribute_name,
            req.task_category,
        )?;
        self.store
            .write_ack(partition, req.updated_inclusive_read_level.into(), false)
            .await
            .map_err(store_error)
    }

    async fn delete_history_dlq_tasks(&self, req: HistoryDLQDeleteTasksRequest) -> Result<()> {
        self.allow()?;
        let partition = partition(
            req.shard_id,
            &req.domain_id,
            &req.cluster_attribute_scope,
            &req.cluster_attribute_name,
            req.task_category,
        )?;
        self.store
            .delete_tasks(partition, req.exclusive_max_task_key.into())
            .await
            .map_err(store_error)
    }
}

#[cfg(all(
    test,
    any(feature = "cassandra", feature = "mongodb", feature = "dynamodb")
))]
mod tests {
    use super::*;
    use crate::task::deps::{CloseExecutionTask, UserTimerTask, WorkflowIdentifier};

    fn workflow() -> WorkflowIdentifier {
        WorkflowIdentifier {
            domain_id: "10000000-0000-4000-8000-000000000001".into(),
            workflow_id: "workflow".into(),
            run_id: "10000000-0000-4000-8000-000000000002".into(),
        }
    }

    #[test]
    fn transfer_payload_omits_unused_target_uuids_and_uses_row_key() {
        let task = CloseExecutionTask {
            workflow_identifier: workflow(),
            ..Default::default()
        };
        let payload = encode_task(&task, Encoding::ThriftRW).unwrap();
        let value = Encoding::ThriftRW.decode(&payload.data).unwrap();
        assert!(value.get(18).is_none());
        assert!(value.get(22).is_none());
        let task = decode_task(
            HistoryTaskCategory::Transfer,
            DlqTask {
                key: HistoryTaskKey::new_immediate_task_key(42).into(),
                payload,
            },
        )
        .unwrap();
        assert_eq!(task.get_task_id(), 42);
        assert_eq!(task.get_visibility_timestamp(), Time(0));
        assert!(task.as_any().is::<CloseExecutionTask>());
    }

    #[test]
    fn snappy_timer_payload_recovers_timestamp_and_id_from_row() {
        let task = UserTimerTask {
            workflow_identifier: workflow(),
            event_id: 9,
            ..Default::default()
        };
        let key = HistoryTaskKey::new(Time(1_700_000_000_001_000_000), 18);
        let task = decode_task(
            HistoryTaskCategory::Timer,
            DlqTask {
                key: key.into(),
                payload: encode_task(&task, Encoding::ThriftRWSnappy).unwrap(),
            },
        )
        .unwrap();
        assert_eq!(task.get_task_key(), key);
        assert_eq!(
            task.as_any()
                .downcast_ref::<UserTimerTask>()
                .unwrap()
                .event_id,
            9
        );
    }

    #[cfg(feature = "cassandra")]
    #[tokio::test]
    #[ignore = "Requires the pinned Go Cassandra schema and Go oracle seed"]
    async fn cassandra_go_round_trip() {
        use crate::task::deps::TaskData;
        use cadence_persistence::cassandra::{CassandraBlockingSession, CassandraSessionConfig};

        let connect = || {
            let cfg =
                CassandraSessionConfig::from_parts(["127.0.0.1".into()], 9042, "", "", "cadence")
                    .unwrap();
            let driver = Arc::new(CassandraBlockingSession::connect(&cfg).unwrap());
            CassandraHistoryTaskDlqManager::new(
                CassandraHistoryTaskDlqStore::new(driver),
                None,
                Arc::new(|| "thriftrw_snappy".into()),
            )
        };
        let manager = connect();
        let domain_id = workflow().domain_id;
        let ack_request = HistoryDLQGetAckLevelsRequest {
            shard_id: 1,
            ..Default::default()
        };
        let acks = manager
            .get_history_dlq_ack_levels(ack_request.clone())
            .await
            .unwrap();
        assert_eq!(acks.len(), 1);
        assert_eq!(acks[0].ack_level_visibility_ts, ZERO_TIME);
        assert_eq!(acks[0].ack_level_task_id, 0);
        let create_request = |category, scope: &str, name: &str| CreateHistoryDLQAckLevelRequest {
            shard_id: 1,
            domain_id: domain_id.clone(),
            cluster_attribute_scope: scope.into(),
            cluster_attribute_name: name.into(),
            task_category: category,
        };
        let write_request =
            |task: Arc<dyn PersistenceTask>, scope: &str, name: &str| CreateHistoryDLQTaskRequest {
                shard_id: 1,
                domain_id: domain_id.clone(),
                domain_name: "test".into(),
                cluster_attribute_scope: scope.into(),
                cluster_attribute_name: name.into(),
                task,
            };
        let transfer = Arc::new(CloseExecutionTask {
            workflow_identifier: workflow(),
            task_data: TaskData {
                task_id: 41,
                version: 8,
                visibility_timestamp: Time(1_700_000_000_000_000_000),
            },
        });
        manager
            .create_history_dlq_task(write_request(transfer, "", ""))
            .await
            .unwrap();
        let timer = Arc::new(UserTimerTask {
            workflow_identifier: workflow(),
            event_id: 9,
            task_data: TaskData {
                task_id: 18,
                version: 8,
                visibility_timestamp: Time(1_700_000_000_001_888_000),
            },
        });
        manager
            .create_history_dlq_task(write_request(timer, "region", "west"))
            .await
            .unwrap();
        manager
            .create_history_dlq_ack_level_if_not_exists(create_request(
                HistoryTaskCategory::Timer,
                "region",
                "west",
            ))
            .await
            .unwrap();

        let read_transfer = HistoryDLQGetTasksRequest {
            shard_id: 1,
            domain_id: domain_id.clone(),
            cluster_attribute_scope: String::new(),
            cluster_attribute_name: String::new(),
            task_category: HistoryTaskCategory::Transfer,
            inclusive_min_task_key: HistoryTaskKey::new(ZERO_TIME, 1),
            exclusive_max_task_key: HistoryTaskKey::new_immediate_task_key(42),
            page_size: 1,
            next_page_token: Vec::new(),
        };
        let first = manager
            .get_history_dlq_tasks(read_transfer.clone())
            .await
            .unwrap();
        assert_eq!(first.tasks.len(), 1);
        assert_eq!(first.tasks[0].get_task_id(), 40);
        assert_eq!(first.tasks[0].get_visibility_timestamp(), Time(0));
        assert!(first.tasks[0].as_any().is::<CloseExecutionTask>());
        let PcTask::Transfer(reinjected) = to_pc_task(first.tasks[0].as_ref()).unwrap() else {
            panic!("expected a transfer task");
        };
        assert_eq!(reinjected.task_list, "from-go");
        assert!(first.page_size_bytes > 0);
        assert!(!first.next_page_token.is_empty());
        let second = manager
            .get_history_dlq_tasks(HistoryDLQGetTasksRequest {
                next_page_token: first.next_page_token,
                ..read_transfer.clone()
            })
            .await
            .unwrap();
        assert_eq!(second.tasks.len(), 1);
        assert_eq!(second.tasks[0].get_task_id(), 41);

        let ack = first.tasks[0].get_task_key();
        manager
            .update_history_dlq_ack_level(HistoryDLQUpdateAckLevelRequest {
                shard_id: 1,
                domain_id: domain_id.clone(),
                cluster_attribute_scope: String::new(),
                cluster_attribute_name: String::new(),
                task_category: HistoryTaskCategory::Transfer,
                updated_inclusive_read_level: ack,
            })
            .await
            .unwrap();
        manager
            .create_history_dlq_ack_level_if_not_exists(create_request(
                HistoryTaskCategory::Transfer,
                "",
                "",
            ))
            .await
            .unwrap();
        manager
            .delete_history_dlq_tasks(HistoryDLQDeleteTasksRequest {
                shard_id: 1,
                domain_id: domain_id.clone(),
                cluster_attribute_scope: String::new(),
                cluster_attribute_name: String::new(),
                task_category: HistoryTaskCategory::Transfer,
                exclusive_max_task_key: ack.next(),
            })
            .await
            .unwrap();
        drop(manager);

        let manager = connect();
        let acks = manager
            .get_history_dlq_ack_levels(HistoryDLQGetAckLevelsRequest {
                domain_id: domain_id.clone(),
                ..ack_request.clone()
            })
            .await
            .unwrap();
        assert_eq!(acks.len(), 2);
        let transfer = acks
            .iter()
            .find(|ack| ack.task_category == HistoryTaskCategory::Transfer)
            .unwrap();
        assert_eq!(transfer.ack_level_task_id, 40);
        assert_eq!(transfer.ack_level_visibility_ts, Time(0));
        let surviving = manager.get_history_dlq_tasks(read_transfer).await.unwrap();
        assert_eq!(surviving.tasks.len(), 1);
        assert_eq!(surviving.tasks[0].get_task_id(), 41);

        let timer_acks = manager
            .get_history_dlq_ack_levels(HistoryDLQGetAckLevelsRequest {
                domain_id: domain_id.clone(),
                cluster_attribute_scope: "region".into(),
                cluster_attribute_name: "west".into(),
                ..ack_request
            })
            .await
            .unwrap();
        assert_eq!(timer_acks.len(), 1);
        assert_eq!(timer_acks[0].task_category, HistoryTaskCategory::Timer);
        let timer = manager
            .get_history_dlq_tasks(HistoryDLQGetTasksRequest {
                shard_id: 1,
                domain_id,
                cluster_attribute_scope: "region".into(),
                cluster_attribute_name: "west".into(),
                task_category: HistoryTaskCategory::Timer,
                inclusive_min_task_key: HistoryTaskKey::new(
                    timer_acks[0].ack_level_visibility_ts,
                    1,
                ),
                exclusive_max_task_key: HistoryTaskKey::maximum(),
                page_size: 100,
                next_page_token: Vec::new(),
            })
            .await
            .unwrap();
        assert_eq!(timer.tasks.len(), 1);
        assert_eq!(
            timer.tasks[0].get_task_key(),
            HistoryTaskKey::new(Time(1_700_000_000_001_000_000), 18)
        );
    }
}
