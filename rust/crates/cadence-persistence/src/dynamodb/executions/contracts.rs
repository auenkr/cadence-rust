use async_trait::async_trait;
use aws_sdk_dynamodb::types::{Delete, TransactWriteItem};

use crate::history_task_sql::{ReplicationDlqPage, ReplicationDlqQuery};
use crate::sqlblobs;

use super::super::publish::decode;
use super::super::{get_str, sdk_error, string, DynamoError};
use super::queues::{decode_task, encode_task, task_query, REPLICATION, TIMER, TRANSFER};
use super::{
    canonical_uuid, encode, error, key, load, run_key, workflow_key, CurrentRow,
    DynamoExecutionStore, Publication, Result, CURRENT, MAX_ATTEMPTS,
};
use crate::history_contract::*;
use crate::history_task_sql::{HistoryTaskPage, HistoryTaskQuery};

#[async_trait]
impl GoExecutionStore for DynamoExecutionStore {
    async fn create_workflow_execution(
        &self,
        request: CreateWorkflowExecutionRequest,
    ) -> Result<CurrentExecution> {
        Self::create_workflow_execution(self, request).await
    }

    async fn get_workflow_execution(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
        _range: i64,
    ) -> Result<WorkflowSnapshot> {
        Self::get_workflow_execution(self, shard, &domain, &workflow, &run).await
    }

    async fn update_workflow_execution(
        &self,
        request: UpdateWorkflowExecutionRequest,
    ) -> Result<()> {
        Self::update_workflow_execution(self, request).await
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        request: ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        Self::conflict_resolve_workflow_execution(self, request).await
    }

    async fn delete_workflow_execution(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
    ) -> Result<()> {
        let pk = workflow_key(shard, &domain, &workflow)?;
        super::super::publish::delete(&self.table, &pk, &run_key(&run)?).await
    }

    async fn delete_current_workflow_execution(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
    ) -> Result<()> {
        let pk = workflow_key(shard, &domain, &workflow)?;
        let run = canonical_uuid(&run)?;
        for _ in 0..MAX_ATTEMPTS {
            let Some(row) = self.row(&pk, CURRENT).await? else {
                return Ok(());
            };
            let revision = get_str(&row, "revision").map_err(error)?.to_owned();
            let current: CurrentExecution = load(&self.table, row).await?;
            if current.run_id != run {
                return Ok(());
            }
            let delete = Delete::builder()
                .table_name(&self.table.name)
                .set_key(Some(key(&pk, CURRENT)))
                .condition_expression("revision = :revision")
                .expression_attribute_values(":revision", string(revision))
                .build()
                .map_err(DynamoError::from)
                .map_err(error)?;
            match self
                .table
                .transact(vec![TransactWriteItem::builder().delete(delete).build()])
                .await
            {
                Ok(()) => return Ok(()),
                Err(err) if err.canceled_at(0) => continue,
                Err(err) => return Err(error(err)),
            }
        }
        Err(PersistenceError::ServiceBusy(
            "current execution changed during deletion".into(),
        ))
    }

    async fn get_current_execution(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
    ) -> Result<CurrentExecution> {
        Self::get_current_execution(self, shard, &domain, &workflow).await
    }

    async fn is_workflow_execution_exists(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
    ) -> Result<bool> {
        let pk = workflow_key(shard, &domain, &workflow)?;
        Ok(self.row(&pk, &run_key(&run)?).await?.is_some())
    }

    async fn list_concrete_executions(&self, filter: ExecutionListFilter) -> Result<ExecutionPage> {
        self.list_executions(filter, false).await
    }

    async fn list_current_executions(&self, filter: ExecutionListFilter) -> Result<ExecutionPage> {
        self.list_executions(filter, true).await
    }

    async fn create_transfer_tasks(&self, shard: i32, tasks: Vec<TransferTask>) -> Result<()> {
        let tasks = tasks
            .into_iter()
            .map(|task| {
                encode_task(
                    task.task_id,
                    task.task_type,
                    0,
                    sqlblobs::transfer_task_to_struct(&task),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        self.create_legacy_tasks(shard, TRANSFER, tasks).await
    }

    async fn get_transfer_tasks(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<TransferTask>> {
        self.get_history_task_page(task_query(shard, TRANSFER, min, max, size))
            .await?
            .tasks
            .into_iter()
            .map(super::queues::transfer_task)
            .collect()
    }

    async fn complete_transfer_task(&self, shard: i32, id: i64) -> Result<()> {
        Self::complete_history_task(self, shard, TRANSFER, 0, id).await
    }

    async fn create_failover_marker_tasks(&self, shard: i32, markers: Vec<Task>) -> Result<()> {
        let tasks = super::queues::failover_markers(markers)?;
        self.create_legacy_tasks(shard, REPLICATION, tasks).await
    }

    async fn create_history_tasks(&self, request: CreateHistoryTasksRequest) -> Result<()> {
        Self::create_history_tasks(self, request).await
    }

    async fn create_timer_tasks(&self, shard: i32, tasks: Vec<TimerTask>) -> Result<()> {
        let tasks = tasks
            .into_iter()
            .map(|task| {
                encode_task(
                    task.task_id,
                    task.task_type,
                    task.visibility_timestamp_unix_nanos,
                    sqlblobs::timer_task_to_struct(&task),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        self.create_legacy_tasks(shard, TIMER, tasks).await
    }

    async fn select_timer_tasks(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<TimerTask>> {
        Ok(self
            .select_timer_tasks_page(shard, min, max, size, Vec::new())
            .await?
            .0)
    }

    async fn select_timer_tasks_page(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<(Vec<TimerTask>, Vec<u8>)> {
        let page = self
            .get_history_task_page(HistoryTaskQuery {
                next_page_token,
                ..task_query(shard, TIMER, min, max, size)
            })
            .await?;
        let tasks = page
            .tasks
            .into_iter()
            .map(|task| {
                let mut timer = decode_task(&task, sqlblobs::timer_task_from_struct)?;
                timer.task_id = task.task_id;
                timer.visibility_timestamp_unix_nanos = task.visibility_timestamp_unix_nanos;
                Ok(timer)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((tasks, page.next_page_token))
    }

    async fn complete_timer_task(&self, shard: i32, time: i64, id: i64) -> Result<()> {
        Self::complete_history_task(self, shard, TIMER, time, id).await
    }

    async fn select_workflow_timer_tasks(
        &self,
        request: SelectWorkflowTimerTasksRequest,
    ) -> Result<Vec<HistoryTaskKey>> {
        match Self::get_workflow_execution(
            self,
            request.shard_id,
            &request.domain_id,
            &request.workflow_id,
            &request.run_id,
        )
        .await
        {
            Ok(state) => Ok(state.workflow_timer_tasks),
            Err(PersistenceError::EntityNotExists(_)) => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    async fn create_replication_tasks(
        &self,
        shard: i32,
        tasks: Vec<ReplicationTask>,
    ) -> Result<()> {
        let tasks = tasks
            .into_iter()
            .map(super::queues::encode_replication_task)
            .collect::<Result<Vec<_>>>()?;
        self.create_legacy_tasks(shard, REPLICATION, tasks).await
    }

    async fn get_replication_tasks(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<ReplicationTask>> {
        self.get_history_task_page(task_query(shard, REPLICATION, min, max, size))
            .await?
            .tasks
            .into_iter()
            .map(super::queues::replication_task)
            .collect()
    }

    async fn complete_replication_task(&self, shard: i32, id: i64) -> Result<()> {
        Self::complete_history_task(self, shard, REPLICATION, 0, id).await
    }

    async fn get_replication_dlq_size(&self, shard: i32, source: String) -> Result<i64> {
        self.dlq_size(shard, &source).await
    }

    async fn delete_replication_task_from_dlq(
        &self,
        shard: i32,
        source: String,
        id: i64,
    ) -> Result<()> {
        self.delete_dlq_task(shard, &source, id).await
    }

    async fn put_replication_task_to_dlq(
        &self,
        shard: i32,
        source: String,
        task: ReplicationTask,
    ) -> Result<()> {
        self.put_dlq_task(shard, &source, task).await
    }

    async fn get_replication_tasks_from_dlq(
        &self,
        source: String,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<ReplicationTask>> {
        Ok(self
            .dlq_page(ReplicationDlqQuery {
                shard_id: self.shard_id,
                source_cluster: source,
                read_level: min,
                max_read_level: max,
                page_size: size,
                ..Default::default()
            })
            .await?
            .tasks)
    }

    async fn range_delete_replication_tasks_from_dlq(
        &self,
        source: String,
        max: i64,
        size: i32,
    ) -> Result<u64> {
        self.delete_dlq_range(self.shard_id, &source, i64::MIN, max, size)
            .await
    }

    async fn create_cross_cluster_tasks(
        &self,
        shard: i32,
        tasks: Vec<CrossClusterTask>,
    ) -> Result<()> {
        self.write_cross_tasks(shard, tasks).await
    }

    async fn get_cross_cluster_tasks(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<CrossClusterTask>> {
        self.read_cross_tasks(shard, min, max, size).await
    }

    async fn complete_cross_cluster_task(&self, shard: i32, id: i64) -> Result<()> {
        self.complete_cross_task(shard, id).await
    }

    async fn create_replication_tasks_from_dlq(
        &self,
        _source: String,
        tasks: Vec<ReplicationTask>,
    ) -> Result<()> {
        self.create_replication_tasks(self.shard_id, tasks).await
    }

    async fn get_history_tasks(
        &self,
        range: TaskRange,
        category: HistoryTaskCategory,
    ) -> Result<Vec<Task>> {
        Ok(self
            .get_history_task_page(task_query(
                range.shard_id,
                category,
                range.min_task_id,
                range.max_task_id,
                range.batch_size,
            ))
            .await?
            .tasks)
    }

    async fn complete_history_task(
        &self,
        shard: i32,
        category: HistoryTaskCategory,
        id: i64,
    ) -> Result<()> {
        Self::complete_history_task(self, shard, category, 0, id).await
    }

    async fn range_complete_history_tasks(
        &self,
        range: TaskRange,
        category: HistoryTaskCategory,
    ) -> Result<u64> {
        self.complete_task_range(task_query(
            range.shard_id,
            category,
            range.min_task_id,
            range.max_task_id,
            range.batch_size,
        ))
        .await
    }

    async fn get_replication_dlq_page(
        &self,
        request: ReplicationDlqQuery,
    ) -> Result<ReplicationDlqPage> {
        self.dlq_page(request).await
    }

    async fn range_delete_replication_dlq_page(
        &self,
        shard: i32,
        source: String,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<u64> {
        let Some(last) = max.checked_sub(1).filter(|last| *last >= min) else {
            return Ok(0);
        };
        self.delete_dlq_range(shard, &source, min, last, size).await
    }

    async fn get_history_task_page(&self, request: HistoryTaskQuery) -> Result<HistoryTaskPage> {
        Self::get_history_task_page(self, request).await
    }

    async fn complete_history_task_batch(
        &self,
        shard: i32,
        category: HistoryTaskCategory,
        keys: Vec<(i64, i64)>,
    ) -> Result<()> {
        self.complete_task_keys(shard, &category, keys).await
    }

    async fn range_complete_history_task_page(&self, request: HistoryTaskQuery) -> Result<u64> {
        self.complete_task_range(request).await
    }

    async fn create_failover_markers_with_range(
        &self,
        shard: i32,
        range: i64,
        markers: Vec<Task>,
    ) -> Result<()> {
        let tasks = super::queues::failover_markers(markers)?;
        self.create_tasks_at_range(shard, range, REPLICATION, tasks)
            .await
    }

    async fn get_active_cluster_selection_policy(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
    ) -> Result<Option<DataBlob>> {
        match Self::get_workflow_execution(self, shard, &domain, &workflow, &run).await {
            Ok(state) => Ok(state.execution_info.active_cluster_selection_policy),
            Err(PersistenceError::EntityNotExists(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn delete_active_cluster_selection_policy(
        &self,
        shard: i32,
        domain: String,
        workflow: String,
        run: String,
    ) -> Result<()> {
        let pk = workflow_key(shard, &domain, &workflow)?;
        let sk = run_key(&run)?;
        for _ in 0..MAX_ATTEMPTS {
            let Some(row) = self.row(&pk, &sk).await? else {
                return Ok(());
            };
            let mut state: WorkflowSnapshot = load(&self.table, row.clone()).await?;
            if state
                .execution_info
                .active_cluster_selection_policy
                .take()
                .is_none()
            {
                return Ok(());
            }
            let mut publication = Publication::unfenced(&self.table);
            publication.save(&pk, &sk, Some(&row), &state)?;
            if publication.publish().await? {
                return Ok(());
            }
        }
        Err(PersistenceError::ServiceBusy(
            "execution changed during policy deletion".into(),
        ))
    }
}

impl DynamoExecutionStore {
    async fn list_executions(
        &self,
        filter: ExecutionListFilter,
        current: bool,
    ) -> Result<ExecutionPage> {
        if filter.page_size <= 0 {
            return Err(PersistenceError::InvalidArgument(
                "execution page size must be positive".into(),
            ));
        }
        let prefix = match (&filter.workflow_id, filter.domain_id.is_empty()) {
            (Some(workflow), false) => workflow_key(filter.shard_id, &filter.domain_id, workflow)?,
            (_, false) => format!(
                "history-execution#{}#{}#",
                filter.shard_id,
                canonical_uuid(&filter.domain_id)?
            ),
            _ => format!("history-execution#{}#", filter.shard_id),
        };
        let mut cursor = if filter.next_page_token.is_empty() {
            None
        } else {
            let (pk, sk): (String, String) = decode(&filter.next_page_token)
                .map_err(|err| PersistenceError::InvalidArgument(err.to_string()))?;
            Some(key(&pk, &sk))
        };
        let mut result = ExecutionPage::default();
        while result.executions.len() < filter.page_size as usize {
            let page = self
                .table
                .client
                .scan()
                .table_name(&self.table.name)
                .consistent_read(true)
                .filter_expression("begins_with(pk, :pk) AND begins_with(sk, :sk)")
                .expression_attribute_values(":pk", string(&prefix))
                .expression_attribute_values(":sk", string(if current { CURRENT } else { "run#" }))
                .set_exclusive_start_key(cursor)
                .limit(filter.page_size - result.executions.len() as i32)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for row in page.items.unwrap_or_default() {
                let state = if current {
                    self.listed_current(row).await?
                } else {
                    load(&self.table, row).await?
                };
                if filter
                    .workflow_id
                    .as_ref()
                    .is_none_or(|workflow| *workflow == state.execution_info.workflow_id)
                {
                    result.executions.push(state);
                }
            }
            cursor = page.last_evaluated_key.filter(|row| !row.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        if let Some(row) = cursor {
            result.next_page_token = encode(&(
                get_str(&row, "pk").map_err(error)?,
                get_str(&row, "sk").map_err(error)?,
            ))?;
        }
        Ok(result)
    }

    async fn listed_current(&self, row: super::super::Item) -> Result<WorkflowSnapshot> {
        let pk = get_str(&row, "pk").map_err(error)?.to_owned();
        let (_, domain, _) = pk
            .split_once('#')
            .and_then(|(_, rest)| rest.split_once('#'))
            .and_then(|(shard, rest)| {
                rest.split_once('#')
                    .map(|(domain, hash)| (shard, domain, hash))
            })
            .ok_or_else(|| {
                PersistenceError::InternalDataInconsistency("invalid execution partition".into())
            })?;
        let CurrentRow {
            execution,
            workflow_id,
        } = load(&self.table, row).await?;
        let workflow_id = match workflow_id {
            Some(workflow) => workflow,
            None => {
                let row = self
                    .row(&pk, &run_key(&execution.run_id)?)
                    .await?
                    .ok_or_else(|| {
                        PersistenceError::InternalDataInconsistency(
                            "legacy current execution has no run row".into(),
                        )
                    })?;
                load::<WorkflowSnapshot>(&self.table, row)
                    .await?
                    .execution_info
                    .workflow_id
            }
        };
        Ok(WorkflowSnapshot {
            execution_info: WorkflowExecutionInfo {
                domain_id: domain.to_owned(),
                workflow_id,
                run_id: execution.run_id,
                create_request_id: execution.create_request_id,
                state: execution.state,
                close_status: execution.close_status,
                ..Default::default()
            },
            start_version: execution.start_version,
            last_write_version: execution.last_write_version,
            ..Default::default()
        })
    }
}
