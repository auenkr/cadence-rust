use uuid::Uuid;

use super::MongoDb;
use crate::config_store::{ConfigStoreRow, ConfigWriteError};
use crate::matching_blob::TaskListDataBytes;
use crate::matching_native_task_store::{
    self, AllocatedTaskBytes, MatchingTaskStoreBytes, TaskListKeyBytes, TaskListRecordBytes,
};
use crate::matching_task_store::{
    AllocatedTask, BackendErrorKind, ListTaskListPage, MatchingTaskStore, OrphanTask, Result,
    StorageError, TaskListKey, TaskListPageToken, TaskListRecord,
};

impl MatchingTaskStore for MongoDb {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<ConfigStoreRow>, String> {
        MongoDb::fetch_latest_config(self, row_type)
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> std::result::Result<(), ConfigWriteError> {
        self.update_config(row_type, row)
    }

    fn get_task_list(&self, _key: &TaskListKey) -> Result<TaskListRecord> {
        panic!("TODO")
    }

    fn lease(
        &self,
        _key: &TaskListKey,
        _kind: i16,
        _previous_range: i64,
        _now_nanos: i64,
    ) -> Result<TaskListRecord> {
        panic!("TODO")
    }

    fn update_task_list(
        &self,
        _key: &TaskListKey,
        _range: i64,
        _data: crate::matching_blob::TaskListData,
        _now_nanos: i64,
    ) -> Result<()> {
        panic!("TODO")
    }

    fn create_tasks_with_domains(
        &self,
        _key: &TaskListKey,
        _range: i64,
        _now_nanos: i64,
        _tasks: &[(Uuid, &AllocatedTask)],
    ) -> Result<()> {
        panic!("TODO")
    }

    fn get_tasks(
        &self,
        _key: &TaskListKey,
        _read_level: i64,
        _max_read_level: i64,
        _batch_size: i64,
    ) -> Result<Vec<AllocatedTask>> {
        panic!("TODO")
    }

    fn task_list_size(&self, _key: &TaskListKey, _ack_level: i64) -> Result<i64> {
        panic!("TODO")
    }

    fn complete_task(&self, _key: &TaskListKey, _task_id: i64) -> Result<()> {
        panic!("TODO")
    }

    fn complete_tasks_less_than(
        &self,
        _key: &TaskListKey,
        _inclusive_task_id: i64,
        _limit: i64,
    ) -> Result<usize> {
        panic!("TODO")
    }

    fn delete_task_list(&self, _key: &TaskListKey, _range: i64) -> Result<()> {
        panic!("TODO")
    }

    fn list_task_list(
        &self,
        _page_size: usize,
        _token: Option<&TaskListPageToken>,
    ) -> Result<ListTaskListPage> {
        Err(StorageError::Backend {
            kind: BackendErrorKind::Internal,
            message: "unsupported operation".into(),
        })
    }

    fn get_orphan_tasks(&self, _limit: i64) -> Result<Vec<OrphanTask>> {
        Err(StorageError::Backend {
            kind: BackendErrorKind::Internal,
            message: "Unimplemented call to GetOrphanTasks for NoSQL".into(),
        })
    }
}

impl MatchingTaskStoreBytes for MongoDb {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<ConfigStoreRow>, String> {
        MongoDb::fetch_latest_config(self, row_type)
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> std::result::Result<(), ConfigWriteError> {
        self.update_config(row_type, row)
    }

    fn get_task_list(
        &self,
        _key: &TaskListKeyBytes,
    ) -> matching_native_task_store::Result<TaskListRecordBytes> {
        panic!("TODO")
    }

    fn lease(
        &self,
        _key: &TaskListKeyBytes,
        _kind: i16,
        _previous_range: i64,
        _now_nanos: i64,
    ) -> matching_native_task_store::Result<TaskListRecordBytes> {
        panic!("TODO")
    }

    fn update_task_list(
        &self,
        _key: &TaskListKeyBytes,
        _range: i64,
        _data: TaskListDataBytes,
        _now_nanos: i64,
    ) -> matching_native_task_store::Result<()> {
        panic!("TODO")
    }

    fn create_tasks_with_domains(
        &self,
        _key: &TaskListKeyBytes,
        _range: i64,
        _now_nanos: i64,
        _tasks: &[(Uuid, &AllocatedTaskBytes)],
    ) -> matching_native_task_store::Result<()> {
        panic!("TODO")
    }

    fn get_tasks(
        &self,
        _key: &TaskListKeyBytes,
        _read_level: i64,
        _max_read_level: i64,
        _batch_size: i64,
    ) -> matching_native_task_store::Result<Vec<AllocatedTaskBytes>> {
        panic!("TODO")
    }

    fn task_list_size(
        &self,
        _key: &TaskListKeyBytes,
        _ack_level: i64,
    ) -> matching_native_task_store::Result<i64> {
        panic!("TODO")
    }

    fn complete_task(
        &self,
        _key: &TaskListKeyBytes,
        _task_id: i64,
    ) -> matching_native_task_store::Result<()> {
        panic!("TODO")
    }

    fn complete_tasks_less_than(
        &self,
        _key: &TaskListKeyBytes,
        _inclusive_task_id: i64,
        _limit: i64,
    ) -> matching_native_task_store::Result<usize> {
        panic!("TODO")
    }

    fn delete_task_list(
        &self,
        _key: &TaskListKeyBytes,
        _range: i64,
    ) -> matching_native_task_store::Result<()> {
        panic!("TODO")
    }
}
