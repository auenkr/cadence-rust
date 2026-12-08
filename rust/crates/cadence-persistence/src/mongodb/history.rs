use super::MongoDb;
use crate::{
    history_contract::{
        ConflictResolveWorkflowExecutionRequest, CreateHistoryTasksRequest,
        CreateWorkflowExecutionRequest, CrossClusterTask, CurrentExecution, DataBlob,
        ExecutionListFilter, ExecutionPage, GoExecutionStore, GoHistoryV2Store, HistoryBranchPage,
        HistoryBranchRequest, HistoryTaskCategory, HistoryTaskKey, HistoryTreeBranch,
        HistoryTreePage, PersistenceError, ReplicationTask, SelectWorkflowTimerTasksRequest, Task,
        TaskRange, TimerTask, TransferTask, UpdateWorkflowExecutionRequest, WorkflowSnapshot,
    },
    history_reader::{CurrentExecutionRow, HistoryNodeRow, HistoryNodeStore, HistoryReadError},
    history_sql::{HistoryPersistenceError, ShardRow, ShardStore},
    visibility_reader::{VisibilityError, VisibilityFilter, VisibilityRow, VisibilityStore},
};
#[async_trait::async_trait]
impl GoExecutionStore for MongoDb {
    async fn create_workflow_execution(
        &self,
        _request: CreateWorkflowExecutionRequest,
    ) -> Result<CurrentExecution, PersistenceError> {
        panic!("TODO")
    }

    async fn get_workflow_execution(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
        _range_id: i64,
    ) -> Result<WorkflowSnapshot, PersistenceError> {
        panic!("TODO")
    }

    async fn update_workflow_execution(
        &self,
        _request: UpdateWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        _request: ConflictResolveWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn delete_workflow_execution(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn delete_current_workflow_execution(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_current_execution(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
    ) -> Result<CurrentExecution, PersistenceError> {
        panic!("TODO")
    }

    async fn is_workflow_execution_exists(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
    ) -> Result<bool, PersistenceError> {
        panic!("TODO")
    }

    async fn list_concrete_executions(
        &self,
        _filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        panic!("TODO")
    }

    async fn list_current_executions(
        &self,
        _filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        panic!("TODO")
    }

    async fn create_transfer_tasks(
        &self,
        _shard_id: i32,
        _tasks: Vec<TransferTask>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_transfer_tasks(
        &self,
        _shard_id: i32,
        _min_id: i64,
        _max_id: i64,
        _batch_size: i32,
    ) -> Result<Vec<TransferTask>, PersistenceError> {
        panic!("TODO")
    }

    async fn complete_transfer_task(
        &self,
        _shard_id: i32,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn create_failover_marker_tasks(
        &self,
        _shard_id: i32,
        _tasks: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn create_history_tasks(
        &self,
        _request: CreateHistoryTasksRequest,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn create_timer_tasks(
        &self,
        _shard_id: i32,
        _tasks: Vec<TimerTask>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn select_timer_tasks(
        &self,
        _shard_id: i32,
        _min_timestamp: i64,
        _max_timestamp: i64,
        _batch_size: i32,
    ) -> Result<Vec<TimerTask>, PersistenceError> {
        panic!("TODO")
    }

    async fn select_timer_tasks_page(
        &self,
        _shard_id: i32,
        _min_timestamp: i64,
        _max_timestamp: i64,
        _batch_size: i32,
        _next_page_token: Vec<u8>,
    ) -> Result<(Vec<TimerTask>, Vec<u8>), PersistenceError> {
        panic!("TODO")
    }

    async fn complete_timer_task(
        &self,
        _shard_id: i32,
        _visibility_timestamp: i64,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn select_workflow_timer_tasks(
        &self,
        _request: SelectWorkflowTimerTasksRequest,
    ) -> Result<Vec<HistoryTaskKey>, PersistenceError> {
        panic!("TODO")
    }

    async fn create_replication_tasks(
        &self,
        _shard_id: i32,
        _tasks: Vec<ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_replication_tasks(
        &self,
        _shard_id: i32,
        _min_id: i64,
        _max_id: i64,
        _batch_size: i32,
    ) -> Result<Vec<ReplicationTask>, PersistenceError> {
        panic!("TODO")
    }

    async fn complete_replication_task(
        &self,
        _shard_id: i32,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_replication_dlq_size(
        &self,
        _shard_id: i32,
        _source_cluster: String,
    ) -> Result<i64, PersistenceError> {
        panic!("TODO")
    }

    async fn delete_replication_task_from_dlq(
        &self,
        _shard_id: i32,
        _source_cluster: String,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn put_replication_task_to_dlq(
        &self,
        _shard_id: i32,
        _source_cluster: String,
        _task: ReplicationTask,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_replication_tasks_from_dlq(
        &self,
        _source_cluster: String,
        _min_id: i64,
        _max_id: i64,
        _batch_size: i32,
    ) -> Result<Vec<ReplicationTask>, PersistenceError> {
        panic!("TODO")
    }

    async fn range_delete_replication_tasks_from_dlq(
        &self,
        _source_cluster: String,
        _inclusive_max_id: i64,
        _page_size: i32,
    ) -> Result<u64, PersistenceError> {
        panic!("TODO")
    }

    async fn create_cross_cluster_tasks(
        &self,
        _shard_id: i32,
        _tasks: Vec<CrossClusterTask>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_cross_cluster_tasks(
        &self,
        _shard_id: i32,
        _min_id: i64,
        _max_id: i64,
        _batch_size: i32,
    ) -> Result<Vec<CrossClusterTask>, PersistenceError> {
        panic!("TODO")
    }

    async fn complete_cross_cluster_task(
        &self,
        _shard_id: i32,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn create_replication_tasks_from_dlq(
        &self,
        _source_cluster: String,
        _tasks: Vec<ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_history_tasks(
        &self,
        _range: TaskRange,
        _category: HistoryTaskCategory,
    ) -> Result<Vec<Task>, PersistenceError> {
        panic!("TODO")
    }

    async fn complete_history_task(
        &self,
        _shard_id: i32,
        _category: HistoryTaskCategory,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn range_complete_history_tasks(
        &self,
        _range: TaskRange,
        _category: HistoryTaskCategory,
    ) -> Result<u64, PersistenceError> {
        panic!("TODO")
    }

    async fn get_replication_dlq_page(
        &self,
        _request: crate::history_task_sql::ReplicationDlqQuery,
    ) -> Result<crate::history_task_sql::ReplicationDlqPage, PersistenceError> {
        panic!("TODO")
    }

    async fn range_delete_replication_dlq_page(
        &self,
        _shard_id: i32,
        _source_cluster: String,
        _inclusive_min_id: i64,
        _exclusive_max_id: i64,
        _page_size: i32,
    ) -> Result<u64, PersistenceError> {
        panic!("TODO")
    }

    async fn get_history_task_page(
        &self,
        _request: crate::history_task_sql::HistoryTaskQuery,
    ) -> Result<crate::history_task_sql::HistoryTaskPage, PersistenceError> {
        panic!("TODO")
    }

    async fn complete_history_task_batch(
        &self,
        _shard_id: i32,
        _category: HistoryTaskCategory,
        _keys: Vec<(i64, i64)>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn range_complete_history_task_page(
        &self,
        _request: crate::history_task_sql::HistoryTaskQuery,
    ) -> Result<u64, PersistenceError> {
        panic!("TODO")
    }

    async fn create_failover_markers_with_range(
        &self,
        _shard_id: i32,
        _range_id: i64,
        _markers: Vec<Task>,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_active_cluster_selection_policy(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
    ) -> Result<Option<DataBlob>, PersistenceError> {
        panic!("TODO")
    }

    async fn delete_active_cluster_selection_policy(
        &self,
        _shard_id: i32,
        _domain_id: String,
        _workflow_id: String,
        _run_id: String,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

}
#[async_trait::async_trait]
impl GoHistoryV2Store for MongoDb {
    async fn append_history_nodes(
        &self,
        _request: HistoryBranchRequest,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn read_history_branch(
        &self,
        _request: HistoryBranchRequest,
    ) -> Result<HistoryBranchPage, PersistenceError> {
        panic!("TODO")
    }

    async fn fork_history_branch(
        &self,
        _request: HistoryBranchRequest,
        _fork_node_id: i64,
        _new_branch_id: String,
    ) -> Result<HistoryBranchRequest, PersistenceError> {
        panic!("TODO")
    }

    async fn delete_history_branch(
        &self,
        _request: HistoryBranchRequest,
    ) -> Result<(), PersistenceError> {
        panic!("TODO")
    }

    async fn get_history_tree(
        &self,
        _request: HistoryBranchRequest,
    ) -> Result<Vec<HistoryTreeBranch>, PersistenceError> {
        panic!("TODO")
    }

    async fn get_all_history_tree_branches(
        &self,
        _shard_id: i32,
        _page_size: i32,
        _next_page_token: Vec<u8>,
    ) -> Result<HistoryTreePage, PersistenceError> {
        panic!("TODO")
    }

}

impl HistoryNodeStore for MongoDb {
    fn select_page(
        &self,
        _shard_id: i32,
        _tree_id: [u8; 16],
        _branch_id: [u8; 16],
        _min_node: i64,
        _max_node: i64,
        _limit: i64,
        _token: Option<&[u8]>,
    ) -> Result<(Vec<HistoryNodeRow>, Option<Vec<u8>>), HistoryReadError> {
        panic!("TODO")
    }

    fn select_nodes(
        &self,
        _shard_id: i32,
        _tree_id: [u8; 16],
        _branch_id: [u8; 16],
        _min_node: i64,
        _max_node: i64,
        _limit: i64,
    ) -> Result<Vec<HistoryNodeRow>, HistoryReadError> {
        panic!("TODO")
    }

    fn select_current_execution(
        &self,
        _shard_id: i32,
        _domain_id: [u8; 16],
        _workflow_id: &str,
    ) -> Result<Option<CurrentExecutionRow>, HistoryReadError> {
        panic!("TODO")
    }

    fn select_active_cluster_policy(
        &self,
        _shard_id: i32,
        _domain_id: [u8; 16],
        _workflow_id: &str,
        _run_id: [u8; 16],
    ) -> Result<Option<(Vec<u8>, String)>, HistoryReadError> {
        panic!("TODO")
    }

}
#[async_trait::async_trait]
impl ShardStore for MongoDb {
    async fn create_shard(&self, _row: ShardRow) -> Result<(), HistoryPersistenceError> {
        eprintln!("not implemented...ignore the error for testing...");
        Ok(())
    }

    async fn get_shard(&self, _shard_id: i32) -> Result<ShardRow, HistoryPersistenceError> {
        panic!("TODO")
    }

    async fn update_shard(
        &self,
        _row: ShardRow,
        _previous_range_id: i64,
    ) -> Result<(), HistoryPersistenceError> {
        panic!("TODO")
    }

}

impl VisibilityStore for MongoDb {
    fn admin_delete(&self, _domain_id: &str, _run_id: &str) -> Result<(), VisibilityError> {
        panic!("TODO")
    }

    fn select(&self, _filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>, VisibilityError> {
        panic!("TODO")
    }

    fn get_closed(
        &self,
        _domain_id: &str,
        _run_id: &str,
    ) -> Result<Option<VisibilityRow>, VisibilityError> {
        panic!("TODO")
    }

}
