//! Behavior of the DynamoDB NoSQL stub in the pinned Go source.
//!
//! The Go server never registers this plugin, and calling its constructor
//! directly always returns an error. The methods below preserve the failure
//! behavior of a Go zero-value handle. None of them consumes its arguments.

use std::convert::Infallible;

pub const PLUGIN_NAME: &str = "dynamodb";

#[derive(Debug, thiserror::Error)]
pub enum DynamoDbError {
    #[error("not supported plugin dynamodb, only supported: cassandra")]
    Unregistered,
    #[error("{0}")]
    Operation(&'static str),
    #[error("internal condition fail error")]
    ConditionFailed,
}

#[derive(Debug)]
pub struct DynamoDb {
    _private: (),
}

impl DynamoDb {
    pub fn connect() -> Result<Self, DynamoDbError> {
        Err(DynamoDbError::Operation("TODO"))
    }

    pub fn plugin_name(&self) -> &'static str {
        PLUGIN_NAME
    }

    pub fn is_condition_failed_error(&self, error: Option<&DynamoDbError>) -> bool {
        matches!(error, Some(DynamoDbError::ConditionFailed))
    }
}

// Keep the original method names in the oracle so it can compare against the
// Go interface through reflection. The Rust stubs take no unused arguments.
macro_rules! stubs {
    (
        $(
            $file:literal {
                $( $kind:ident $method:ident as $go_method:ident => $message:literal; )*
            }
        )*
    ) => {
        impl DynamoDb {
            $(
                $(stubs!(@method $kind $method $message);)*
            )*
        }

        #[cfg(test)]
        fn stub_outcomes(db: &DynamoDb) -> std::collections::BTreeMap<&'static str, String> {
            std::collections::BTreeMap::from([
                $(
                    $((stringify!($go_method), stubs!(@outcome $kind db $method)),)*
                )*
            ])
        }
    };
    (@method panic $method:ident $message:literal) => {
        pub fn $method(&self) -> ! {
            panic!($message);
        }
    };
    (@method error $method:ident $message:literal) => {
        pub fn $method(&self) -> Result<Infallible, DynamoDbError> {
            Err(DynamoDbError::Operation($message))
        }
    };
    (@outcome panic $db:ident $method:ident) => {{
        let payload = std::panic::catch_unwind::<_, ()>(|| $db.$method()).unwrap_err();
        let message = payload.downcast_ref::<&str>().expect("string panic payload");
        format!("panic: {message}")
    }};
    (@outcome error $db:ident $method:ident) => {
        format!("error: {}", $db.$method().unwrap_err())
    };
}

stubs! {
    "configStore.go" {
        error insert_config as InsertConfig => "TODO";
        error select_latest_config as SelectLatestConfig => "TODO";
    }
    "db.go" {
        panic close as Close => "TODO";
        panic is_not_found_error as IsNotFoundError => "TODO";
        panic is_timeout_error as IsTimeoutError => "TODO";
        panic is_throttling_error as IsThrottlingError => "TODO";
        panic is_db_unavailable_error as IsDBUnavailableError => "TODO";
    }
    "domain.go" {
        panic insert_domain as InsertDomain => "TODO";
        panic update_domain as UpdateDomain => "TODO";
        panic select_domain as SelectDomain => "TODO";
        panic select_all_domains as SelectAllDomains => "TODO";
        panic delete_domain as DeleteDomain => "TODO";
        panic select_domain_metadata as SelectDomainMetadata => "TODO";
    }
    "domain_audit_log.go" {
        panic insert_domain_audit_log as InsertDomainAuditLog => "TODO: InsertDomainAuditLog not implemented";
        panic select_domain_audit_logs as SelectDomainAuditLogs => "TODO: SelectDomainAuditLogs not implemented";
    }
    "events.go" {
        panic insert_into_history_tree_and_node as InsertIntoHistoryTreeAndNode => "TODO";
        panic select_from_history_node as SelectFromHistoryNode => "TODO";
        panic delete_from_history_tree_and_node as DeleteFromHistoryTreeAndNode => "TODO";
        panic select_all_history_trees as SelectAllHistoryTrees => "TODO";
        panic select_from_history_tree as SelectFromHistoryTree => "TODO";
    }
    "history_dlq.go" {
        error insert_history_dlq_task_row as InsertHistoryDLQTaskRow => "InsertHistoryDLQTaskRow not implemented for DynamoDB";
        error select_history_dlq_task_rows as SelectHistoryDLQTaskRows => "SelectHistoryDLQTaskRows not implemented for DynamoDB";
        error range_delete_history_dlq_task_rows as RangeDeleteHistoryDLQTaskRows => "RangeDeleteHistoryDLQTaskRows not implemented for DynamoDB";
        error select_history_dlq_ack_level_rows as SelectHistoryDLQAckLevelRows => "SelectHistoryDLQAckLevelRows not implemented for DynamoDB";
        error insert_or_update_history_dlq_ack_level_row as InsertOrUpdateHistoryDLQAckLevelRow => "InsertOrUpdateHistoryDLQAckLevelRow not implemented for DynamoDB";
        error insert_history_dlq_ack_level_if_not_exists_row as InsertHistoryDLQAckLevelIfNotExistsRow => "InsertHistoryDLQAckLevelIfNotExistsRow not implemented for DynamoDB";
    }
    "queue.go" {
        panic insert_into_queue as InsertIntoQueue => "TODO";
        panic select_last_enqueued_message_id as SelectLastEnqueuedMessageID => "TODO";
        panic select_messages_from as SelectMessagesFrom => "TODO";
        panic select_messages_between as SelectMessagesBetween => "TODO";
        panic delete_messages_before as DeleteMessagesBefore => "TODO";
        panic delete_messages_in_range as DeleteMessagesInRange => "TODO";
        panic delete_message as DeleteMessage => "TODO";
        panic insert_queue_metadata as InsertQueueMetadata => "TODO";
        panic update_queue_metadata_cas as UpdateQueueMetadataCas => "TODO";
        panic select_queue_metadata as SelectQueueMetadata => "TODO";
        panic get_queue_size as GetQueueSize => "TODO";
    }
    "semaphore_metadata.go" {
        panic insert_semaphore_metadata as InsertSemaphoreMetadata => "TODO: InsertSemaphoreMetadata is not implemented";
        panic select_semaphore_metadata as SelectSemaphoreMetadata => "TODO: SelectSemaphoreMetadata is not implemented";
        panic select_semaphore_metadata_by_domain as SelectSemaphoreMetadataByDomain => "TODO: SelectSemaphoreMetadataByDomain is not implemented";
    }
    "semaphore_tasks.go" {
        panic select_semaphore_task_control_row as SelectSemaphoreTaskControlRow => "TODO: SelectSemaphoreTaskControlRow is not implemented";
        panic insert_semaphore_task_control_row as InsertSemaphoreTaskControlRow => "TODO: InsertSemaphoreTaskControlRow is not implemented";
        panic update_semaphore_task_control_row as UpdateSemaphoreTaskControlRow => "TODO: UpdateSemaphoreTaskControlRow is not implemented";
        panic insert_semaphore_tasks as InsertSemaphoreTasks => "TODO: InsertSemaphoreTasks is not implemented";
        panic select_semaphore_tasks as SelectSemaphoreTasks => "TODO: SelectSemaphoreTasks is not implemented";
        panic range_delete_semaphore_tasks as RangeDeleteSemaphoreTasks => "TODO: RangeDeleteSemaphoreTasks is not implemented";
        panic get_semaphore_tasks_count as GetSemaphoreTasksCount => "TODO: GetSemaphoreTasksCount is not implemented";
    }
    "semaphore_tokens.go" {
        panic grant_semaphore_token as GrantSemaphoreToken => "TODO: GrantSemaphoreToken is not implemented";
        panic release_semaphore_token as ReleaseSemaphoreToken => "TODO: ReleaseSemaphoreToken is not implemented";
        panic select_semaphore_ownership_by_token as SelectSemaphoreOwnershipByToken => "TODO: SelectSemaphoreOwnershipByToken is not implemented";
        panic select_semaphore_ownership_by_owner as SelectSemaphoreOwnershipByOwner => "TODO: SelectSemaphoreOwnershipByOwner is not implemented";
        panic select_semaphore_token_rows_by_bucket as SelectSemaphoreTokenRowsByBucket => "TODO: SelectSemaphoreTokenRowsByBucket is not implemented";
    }
    "shard.go" {
        panic insert_shard as InsertShard => "TODO";
        panic select_shard as SelectShard => "TODO";
        panic update_range_id as UpdateRangeID => "TODO";
        panic update_shard as UpdateShard => "TODO";
    }
    "task.go" {
        panic select_task_list as SelectTaskList => "TODO";
        panic insert_task_list as InsertTaskList => "TODO";
        panic update_task_list as UpdateTaskList => "TODO";
        panic update_task_list_with_ttl as UpdateTaskListWithTTL => "TODO";
        panic list_task_list as ListTaskList => "TODO";
        panic delete_task_list as DeleteTaskList => "TODO";
        panic insert_tasks as InsertTasks => "TODO";
        panic select_tasks as SelectTasks => "TODO";
        panic get_tasks_count as GetTasksCount => "TODO";
        panic range_delete_tasks as RangeDeleteTasks => "TODO";
    }
    "visibility.go" {
        panic insert_visibility as InsertVisibility => "TODO";
        panic update_visibility as UpdateVisibility => "TODO";
        panic select_visibility as SelectVisibility => "TODO";
        panic delete_visibility as DeleteVisibility => "TODO";
        panic select_one_closed_workflow as SelectOneClosedWorkflow => "TODO";
    }
    "workflow.go" {
        panic insert_workflow_execution_with_tasks as InsertWorkflowExecutionWithTasks => "TODO";
        panic update_workflow_execution_with_tasks as UpdateWorkflowExecutionWithTasks => "TODO";
        panic select_current_workflow as SelectCurrentWorkflow => "TODO";
        panic select_workflow_execution as SelectWorkflowExecution => "TODO";
        panic delete_current_workflow as DeleteCurrentWorkflow => "TODO";
        panic delete_workflow_execution as DeleteWorkflowExecution => "TODO";
        panic select_workflow_timer_tasks as SelectWorkflowTimerTasks => "TODO";
        panic select_all_current_workflows as SelectAllCurrentWorkflows => "TODO";
        panic select_all_workflow_executions as SelectAllWorkflowExecutions => "TODO";
        panic is_workflow_execution_exists as IsWorkflowExecutionExists => "TODO";
        panic select_transfer_tasks_order_by_task_id as SelectTransferTasksOrderByTaskID => "TODO";
        panic delete_transfer_task as DeleteTransferTask => "TODO";
        panic range_delete_transfer_tasks as RangeDeleteTransferTasks => "TODO";
        panic select_visibility_tasks_order_by_task_id as SelectVisibilityTasksOrderByTaskID => "TODO";
        panic delete_visibility_task as DeleteVisibilityTask => "TODO";
        panic range_delete_visibility_tasks as RangeDeleteVisibilityTasks => "TODO";
        panic select_timer_tasks_order_by_visibility_time as SelectTimerTasksOrderByVisibilityTime => "TODO";
        panic delete_timer_task as DeleteTimerTask => "TODO";
        panic range_delete_timer_tasks as RangeDeleteTimerTasks => "TODO";
        panic select_replication_tasks_order_by_task_id as SelectReplicationTasksOrderByTaskID => "TODO";
        panic delete_replication_task as DeleteReplicationTask => "TODO";
        panic range_delete_replication_tasks as RangeDeleteReplicationTasks => "TODO";
        panic insert_replication_task as InsertReplicationTask => "TODO";
        panic insert_history_tasks as InsertHistoryTasks => "TODO";
        panic delete_cross_cluster_task as DeleteCrossClusterTask => "TODO";
        panic insert_replication_dlq_task as InsertReplicationDLQTask => "TODO";
        panic select_replication_dlq_tasks_order_by_task_id as SelectReplicationDLQTasksOrderByTaskID => "TODO";
        panic select_replication_dlq_tasks_count as SelectReplicationDLQTasksCount => "TODO";
        panic delete_replication_dlq_task as DeleteReplicationDLQTask => "TODO";
        panic range_delete_replication_dlq_tasks as RangeDeleteReplicationDLQTasks => "TODO";
        panic select_active_cluster_selection_policy as SelectActiveClusterSelectionPolicy => "TODO";
        panic delete_active_cluster_selection_policy as DeleteActiveClusterSelectionPolicy => "TODO";
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dynamodb_plugin_oracle() {
        let db = DynamoDb { _private: () };
        let mut outcomes = stub_outcomes(&db);
        outcomes.insert("PluginName", db.plugin_name().to_owned());
        outcomes.insert(
            "NewDynamoDB",
            format!("error: {}", DynamoDb::connect().unwrap_err()),
        );
        let sentinel = DynamoDbError::ConditionFailed;
        let same_text = DynamoDbError::Operation("internal condition fail error");
        for (key, error) in [
            ("IsConditionFailedError/nil", None),
            ("IsConditionFailedError/sentinel", Some(&sentinel)),
            ("IsConditionFailedError/same-message", Some(&same_text)),
        ] {
            outcomes.insert(key, db.is_condition_failed_error(error).to_string());
        }
        assert_eq!(outcomes.len(), 108);
        assert_eq!(outcomes["NewDynamoDB"], "error: TODO");
        assert_eq!(outcomes["IsConditionFailedError/sentinel"], "true");
        assert_eq!(outcomes["IsConditionFailedError/same-message"], "false");
        if let Some(path) = std::env::var_os("DYNAMODB_RUST_OUTCOMES") {
            std::fs::write(path, serde_json::to_vec(&outcomes).unwrap()).unwrap();
        }
    }
}
