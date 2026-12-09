//! History's execution-store contract over the MongoDB collections.

use async_trait::async_trait;
use cadence_thrift::value::Struct;

use super::{
    MongoCrossClusterTaskStore, MongoDb, MongoHistoryTaskStore, MongoReplicationDlqStore,
    MongoWorkflowStore,
};
use crate::{
    history_contract::*,
    history_execution_cassandra_write::{REPLICATION_RUN, REPLICATION_WORKFLOW},
    history_task_sql::{
        HistoryTaskPage, HistoryTaskQuery, ReplicationDlqPage, ReplicationDlqQuery,
    },
    sqlblobs::{self, Encoding},
};

const TRANSFER: HistoryTaskCategory = HistoryTaskCategory {
    category_id: 1,
    category_type: 1,
};
const TIMER: HistoryTaskCategory = HistoryTaskCategory {
    category_id: 2,
    category_type: 2,
};
const REPLICATION: HistoryTaskCategory = HistoryTaskCategory {
    category_id: 3,
    category_type: 1,
};

#[derive(Clone)]
pub struct MongoExecutionStore {
    workflow: MongoWorkflowStore,
    history_tasks: MongoHistoryTaskStore,
    replication_dlq: MongoReplicationDlqStore,
    cross_cluster: MongoCrossClusterTaskStore,
    encoding: Encoding,
    shard_id: i32,
    range_id: Option<i64>,
    target_cluster: String,
}

impl MongoExecutionStore {
    pub fn open(db: &MongoDb, encoding: Encoding) -> anyhow::Result<Self> {
        let workflow = MongoWorkflowStore::open(db, encoding)?;
        Ok(Self {
            history_tasks: workflow.tasks.clone(),
            workflow,
            replication_dlq: MongoReplicationDlqStore::open(db, encoding)?,
            cross_cluster: MongoCrossClusterTaskStore::open(db, encoding)?,
            encoding,
            shard_id: 0,
            range_id: None,
            target_cluster: String::new(),
        })
    }

    pub fn with_shard(mut self, shard_id: i32, range_id: i64) -> Self {
        self.shard_id = shard_id;
        self.range_id = Some(range_id);
        self
    }

    pub fn with_target_cluster(mut self, cluster: impl Into<String>) -> Self {
        self.target_cluster = cluster.into();
        self
    }

    pub fn history_node_store(
        &self,
        history: super::MongoHistoryV2Store,
    ) -> super::MongoHistoryNodeStore {
        super::MongoHistoryNodeStore::new(history, self.workflow.clone())
    }

    fn encode_task(
        &self,
        task_id: i64,
        task_type: i32,
        visibility_timestamp_unix_nanos: i64,
        payload: cadence_thrift::Result<Struct>,
    ) -> Result<Task, PersistenceError> {
        let data = payload
            .and_then(|payload| self.encoding.encode(&payload))
            .map_err(internal)?;
        Ok(Task {
            task_id,
            task_type,
            visibility_timestamp_unix_nanos,
            data: DataBlob {
                data,
                encoding: self.encoding.as_str().into(),
            },
        })
    }

    async fn insert_tasks(
        &self,
        shard_id: i32,
        range_id: Option<i64>,
        category: HistoryTaskCategory,
        tasks: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        if tasks.is_empty() {
            return Ok(());
        }
        self.history_tasks
            .insert_tasks(shard_id, range_id, [(category, tasks)].into())
            .await
    }

    async fn create_failover_markers(
        &self,
        shard_id: i32,
        range_id: Option<i64>,
        markers: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        let tasks = markers
            .into_iter()
            .map(|marker| {
                let mut task = sqlblobs::replication_task_from_struct(&decode_task(&marker)?)
                    .map_err(internal)?;
                task.workflow_id = REPLICATION_WORKFLOW.to_owned();
                task.run_id = REPLICATION_RUN.to_string();
                task.task_type = marker.task_type;
                task.first_event_id = -23;
                task.next_event_id = -23;
                task.scheduled_id = -23;
                task.branch_token.clear();
                task.new_run_branch_token.clear();
                task.creation_time_unix_nanos = marker.visibility_timestamp_unix_nanos;
                self.encode_task(
                    marker.task_id,
                    task.task_type,
                    marker.visibility_timestamp_unix_nanos,
                    sqlblobs::replication_task_to_struct(&task),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.insert_tasks(shard_id, range_id, REPLICATION, tasks)
            .await
    }
}

#[async_trait]
impl GoExecutionStore for MongoExecutionStore {
    async fn create_workflow_execution(
        &self,
        request: CreateWorkflowExecutionRequest,
    ) -> Result<CurrentExecution, PersistenceError> {
        self.workflow.create_workflow_execution(request).await
    }

    async fn get_workflow_execution(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
        _range_id: i64,
    ) -> Result<WorkflowSnapshot, PersistenceError> {
        self.workflow
            .get_workflow_execution(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }

    async fn update_workflow_execution(
        &self,
        request: UpdateWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        self.workflow.update_workflow_execution(request).await
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        request: ConflictResolveWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        self.workflow
            .conflict_resolve_workflow_execution(request)
            .await
    }

    async fn delete_workflow_execution(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.workflow
            .delete_workflow_execution(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }

    async fn delete_current_workflow_execution(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.workflow
            .delete_current_workflow_execution(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }

    async fn get_current_execution(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
    ) -> Result<CurrentExecution, PersistenceError> {
        self.workflow
            .get_current_execution(shard_id, &domain_id, &workflow_id)
            .await
    }

    async fn is_workflow_execution_exists(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
    ) -> Result<bool, PersistenceError> {
        self.workflow
            .is_workflow_execution_exists(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }

    async fn list_concrete_executions(
        &self,
        filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        self.workflow.list_concrete_executions(filter).await
    }

    async fn list_current_executions(
        &self,
        filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        self.workflow.list_current_executions(filter).await
    }

    async fn create_transfer_tasks(
        &self,
        shard_id: i32,
        tasks: Vec<TransferTask>,
    ) -> Result<(), PersistenceError> {
        let tasks = tasks
            .iter()
            .map(|task| {
                self.encode_task(
                    task.task_id,
                    task.task_type,
                    task.visibility_time_unix_nanos,
                    sqlblobs::transfer_task_to_struct(task),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.insert_tasks(shard_id, None, TRANSFER, tasks).await
    }

    async fn get_transfer_tasks(
        &self,
        shard_id: i32,
        min_id: i64,
        max_id: i64,
        batch_size: i32,
    ) -> Result<Vec<TransferTask>, PersistenceError> {
        self.get_history_tasks(
            TaskRange {
                shard_id,
                min_task_id: min_id,
                max_task_id: max_id,
                batch_size,
            },
            TRANSFER,
        )
        .await?
        .into_iter()
        .map(|row| {
            let mut task =
                sqlblobs::transfer_task_from_struct(&decode_task(&row)?).map_err(internal)?;
            task.task_id = row.task_id;
            Ok(task)
        })
        .collect()
    }

    async fn complete_transfer_task(
        &self,
        shard_id: i32,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.history_tasks
            .complete(shard_id, TRANSFER, task_id, 0)
            .await
    }

    async fn create_failover_marker_tasks(
        &self,
        shard_id: i32,
        tasks: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        self.create_failover_markers(shard_id, self.range_id, tasks)
            .await
    }

    async fn create_history_tasks(
        &self,
        request: CreateHistoryTasksRequest,
    ) -> Result<(), PersistenceError> {
        self.history_tasks.create_history_tasks(request).await
    }

    async fn create_timer_tasks(
        &self,
        shard_id: i32,
        tasks: Vec<TimerTask>,
    ) -> Result<(), PersistenceError> {
        let tasks = tasks
            .iter()
            .map(|task| {
                self.encode_task(
                    task.task_id,
                    task.task_type,
                    task.visibility_timestamp_unix_nanos,
                    sqlblobs::timer_task_to_struct(task),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.insert_tasks(shard_id, None, TIMER, tasks).await
    }

    async fn select_timer_tasks(
        &self,
        shard_id: i32,
        min_timestamp: i64,
        max_timestamp: i64,
        batch_size: i32,
    ) -> Result<Vec<TimerTask>, PersistenceError> {
        self.select_timer_tasks_page(
            shard_id,
            min_timestamp,
            max_timestamp,
            batch_size,
            Vec::new(),
        )
        .await
        .map(|(tasks, _)| tasks)
    }

    async fn select_timer_tasks_page(
        &self,
        shard_id: i32,
        min_timestamp: i64,
        max_timestamp: i64,
        batch_size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<(Vec<TimerTask>, Vec<u8>), PersistenceError> {
        let page = self
            .history_tasks
            .get_page(HistoryTaskQuery {
                shard_id,
                category: TIMER,
                min_timestamp_unix_nanos: min_timestamp,
                max_timestamp_unix_nanos: max_timestamp,
                page_size: batch_size,
                next_page_token,
                ..Default::default()
            })
            .await?;
        let tasks = page
            .tasks
            .into_iter()
            .map(|row| {
                let mut task =
                    sqlblobs::timer_task_from_struct(&decode_task(&row)?).map_err(internal)?;
                task.task_id = row.task_id;
                task.visibility_timestamp_unix_nanos = row.visibility_timestamp_unix_nanos;
                Ok(task)
            })
            .collect::<Result<Vec<_>, PersistenceError>>()?;
        Ok((tasks, page.next_page_token))
    }

    async fn complete_timer_task(
        &self,
        shard_id: i32,
        visibility_timestamp: i64,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.history_tasks
            .complete(shard_id, TIMER, task_id, visibility_timestamp)
            .await
    }

    async fn select_workflow_timer_tasks(
        &self,
        request: SelectWorkflowTimerTasksRequest,
    ) -> Result<Vec<HistoryTaskKey>, PersistenceError> {
        self.workflow.select_workflow_timer_tasks(request).await
    }

    async fn create_replication_tasks(
        &self,
        shard_id: i32,
        tasks: Vec<ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        let tasks = tasks
            .iter()
            .map(|task| {
                self.encode_task(
                    task.task_id,
                    task.task_type,
                    task.creation_time_unix_nanos,
                    sqlblobs::replication_task_to_struct(task),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.insert_tasks(shard_id, None, REPLICATION, tasks).await
    }

    async fn get_replication_tasks(
        &self,
        shard_id: i32,
        min_id: i64,
        max_id: i64,
        batch_size: i32,
    ) -> Result<Vec<ReplicationTask>, PersistenceError> {
        self.get_history_tasks(
            TaskRange {
                shard_id,
                min_task_id: min_id,
                max_task_id: max_id,
                batch_size,
            },
            REPLICATION,
        )
        .await?
        .into_iter()
        .map(|row| {
            let mut task =
                sqlblobs::replication_task_from_struct(&decode_task(&row)?).map_err(internal)?;
            task.task_id = row.task_id;
            Ok(task)
        })
        .collect()
    }

    async fn complete_replication_task(
        &self,
        shard_id: i32,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.history_tasks
            .complete(shard_id, REPLICATION, task_id, 0)
            .await
    }

    async fn get_replication_dlq_size(
        &self,
        shard_id: i32,
        source_cluster: String,
    ) -> Result<i64, PersistenceError> {
        self.replication_dlq.count(shard_id, source_cluster).await
    }

    async fn delete_replication_task_from_dlq(
        &self,
        shard_id: i32,
        source_cluster: String,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.replication_dlq
            .delete(shard_id, source_cluster, task_id)
            .await
    }

    async fn put_replication_task_to_dlq(
        &self,
        shard_id: i32,
        source_cluster: String,
        task: ReplicationTask,
    ) -> Result<(), PersistenceError> {
        self.replication_dlq
            .put(shard_id, source_cluster, task)
            .await
    }

    async fn get_replication_tasks_from_dlq(
        &self,
        source_cluster: String,
        min_id: i64,
        max_id: i64,
        batch_size: i32,
    ) -> Result<Vec<ReplicationTask>, PersistenceError> {
        self.replication_dlq
            .get_page(ReplicationDlqQuery {
                shard_id: self.shard_id,
                source_cluster,
                read_level: min_id,
                max_read_level: max_id,
                page_size: batch_size,
                next_page_token: Vec::new(),
            })
            .await
            .map(|page| page.tasks)
    }

    async fn range_delete_replication_tasks_from_dlq(
        &self,
        source_cluster: String,
        inclusive_max_id: i64,
        page_size: i32,
    ) -> Result<u64, PersistenceError> {
        self.replication_dlq
            .range_delete_through(self.shard_id, source_cluster, inclusive_max_id, page_size)
            .await
    }

    async fn create_cross_cluster_tasks(
        &self,
        shard_id: i32,
        tasks: Vec<CrossClusterTask>,
    ) -> Result<(), PersistenceError> {
        self.cross_cluster.create(shard_id, tasks).await
    }

    async fn get_cross_cluster_tasks(
        &self,
        shard_id: i32,
        min_id: i64,
        max_id: i64,
        batch_size: i32,
    ) -> Result<Vec<CrossClusterTask>, PersistenceError> {
        self.cross_cluster
            .get(shard_id, &self.target_cluster, min_id, max_id, batch_size)
            .await
    }

    async fn complete_cross_cluster_task(
        &self,
        shard_id: i32,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.cross_cluster
            .complete(shard_id, &self.target_cluster, task_id)
            .await
    }

    async fn create_replication_tasks_from_dlq(
        &self,
        _source_cluster: String,
        tasks: Vec<ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        self.create_replication_tasks(self.shard_id, tasks).await
    }

    async fn get_history_tasks(
        &self,
        range: TaskRange,
        category: HistoryTaskCategory,
    ) -> Result<Vec<Task>, PersistenceError> {
        self.history_tasks
            .get_page(task_query(range, category))
            .await
            .map(|page| page.tasks)
    }

    async fn complete_history_task(
        &self,
        shard_id: i32,
        category: HistoryTaskCategory,
        task_id: i64,
    ) -> Result<(), PersistenceError> {
        self.history_tasks
            .complete(shard_id, category, task_id, 0)
            .await
    }

    async fn range_complete_history_tasks(
        &self,
        range: TaskRange,
        category: HistoryTaskCategory,
    ) -> Result<u64, PersistenceError> {
        self.history_tasks
            .range_complete(task_query(range, category))
            .await
    }

    async fn get_replication_dlq_page(
        &self,
        request: ReplicationDlqQuery,
    ) -> Result<ReplicationDlqPage, PersistenceError> {
        self.replication_dlq.get_page(request).await
    }

    async fn range_delete_replication_dlq_page(
        &self,
        shard_id: i32,
        source_cluster: String,
        inclusive_min_id: i64,
        exclusive_max_id: i64,
        page_size: i32,
    ) -> Result<u64, PersistenceError> {
        self.replication_dlq
            .range_delete(
                shard_id,
                source_cluster,
                inclusive_min_id,
                exclusive_max_id,
                page_size,
            )
            .await
    }

    async fn get_history_task_page(
        &self,
        request: HistoryTaskQuery,
    ) -> Result<HistoryTaskPage, PersistenceError> {
        self.history_tasks.get_page(request).await
    }

    async fn complete_history_task_batch(
        &self,
        shard_id: i32,
        category: HistoryTaskCategory,
        keys: Vec<(i64, i64)>,
    ) -> Result<(), PersistenceError> {
        self.history_tasks
            .complete_batch(shard_id, category, keys)
            .await
    }

    async fn range_complete_history_task_page(
        &self,
        request: HistoryTaskQuery,
    ) -> Result<u64, PersistenceError> {
        self.history_tasks.range_complete(request).await
    }

    async fn create_failover_markers_with_range(
        &self,
        shard_id: i32,
        range_id: i64,
        markers: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        self.create_failover_markers(shard_id, Some(range_id), markers)
            .await
    }

    async fn get_active_cluster_selection_policy(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
    ) -> Result<Option<DataBlob>, PersistenceError> {
        self.workflow
            .get_active_cluster_selection_policy(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }

    async fn delete_active_cluster_selection_policy(
        &self,
        shard_id: i32,
        domain_id: String,
        workflow_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.workflow
            .delete_active_cluster_selection_policy(shard_id, &domain_id, &workflow_id, &run_id)
            .await
    }
}

fn task_query(range: TaskRange, category: HistoryTaskCategory) -> HistoryTaskQuery {
    HistoryTaskQuery {
        shard_id: range.shard_id,
        category,
        min_task_id: range.min_task_id,
        max_task_id: range.max_task_id,
        min_timestamp_unix_nanos: range.min_task_id,
        max_timestamp_unix_nanos: range.max_task_id,
        page_size: range.batch_size,
        next_page_token: Vec::new(),
    }
}

fn decode_task(task: &Task) -> Result<Struct, PersistenceError> {
    Encoding::parse(&task.data.encoding)
        .and_then(|encoding| encoding.decode(&task.data.data))
        .map_err(internal)
}

fn internal(error: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Internal(error.to_string())
}
