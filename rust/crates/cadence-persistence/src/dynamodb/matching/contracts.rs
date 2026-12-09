use std::collections::BTreeMap;

use crate::config_store::{ConfigStoreRow, ConfigWriteError};
use crate::matching_blob::TaskListData;
use crate::matching_native_task_store::MatchingTaskStoreBytes as Native;
use crate::matching_task_store::{
    self as legacy, AllocatedTask, ListTaskListPage, MatchingTaskStore, OrphanTask, TaskListKey,
    TaskListListItem, TaskListPageToken, TaskListRecord,
};

use super::super::DynamoConfigStore;
use super::*;

impl Native for DynamoMatchingTaskStore {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<ConfigStoreRow>, String> {
        let config = DynamoConfigStore::new(self.table.clone());
        self.driver
            .run(config.fetch_latest_config(row_type))
            .map_err(|error| error.to_string())
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> std::result::Result<(), ConfigWriteError> {
        let config = DynamoConfigStore::new(self.table.clone());
        self.driver.run(config.insert_config(row_type, row))
    }

    fn get_task_list(&self, key: &TaskListKeyBytes) -> Result<TaskListRecordBytes> {
        self.driver.run(self.get_list(&queue_pk(key)))
    }

    fn lease(
        &self,
        key: &TaskListKeyBytes,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> Result<TaskListRecordBytes> {
        self.driver
            .run(self.lease_list(key, kind, previous_range, now_nanos))
    }

    fn update_task_list(
        &self,
        key: &TaskListKeyBytes,
        range: i64,
        mut data: TaskListDataBytes,
        now_nanos: i64,
    ) -> Result<()> {
        data.last_updated_nanos = now_nanos;
        data.expiry_nanos = if matches!(data.kind, 1 | 2) {
            now_nanos.saturating_add(STICKY_LIFETIME_NANOS)
        } else {
            0
        };
        self.driver.run(self.change_list(key, range, Some(data)))
    }

    fn create_tasks_with_domains(
        &self,
        key: &TaskListKeyBytes,
        range: i64,
        _now_nanos: i64,
        tasks: &[(Uuid, &AllocatedTaskBytes)],
    ) -> Result<()> {
        self.driver.run(self.append(key, range, tasks))
    }

    fn get_tasks(
        &self,
        key: &TaskListKeyBytes,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> Result<Vec<AllocatedTaskBytes>> {
        self.driver
            .run(self.read_tasks(&queue_pk(key), read_level, max_read_level, batch_size))
    }

    fn task_list_size(&self, key: &TaskListKeyBytes, ack_level: i64) -> Result<i64> {
        self.driver.run(self.queue_size(&queue_pk(key), ack_level))
    }

    fn complete_task(&self, key: &TaskListKeyBytes, task_id: i64) -> Result<()> {
        let task = task_sk(task_id);
        self.driver
            .run(self.complete(&queue_pk(key), &task, &task, 1))?;
        Ok(())
    }

    fn complete_tasks_less_than(
        &self,
        key: &TaskListKeyBytes,
        inclusive_task_id: i64,
        limit: i64,
    ) -> Result<usize> {
        if limit <= 0 {
            return Err(MatchingTaskStoreError::MissingLimit.into());
        }
        self.driver.run(self.complete(
            &queue_pk(key),
            FIRST_TASK,
            &task_sk(inclusive_task_id),
            limit as usize,
        ))
    }

    fn delete_task_list(&self, key: &TaskListKeyBytes, range: i64) -> Result<()> {
        self.driver.run(self.change_list(key, range, None))
    }
}

fn as_legacy(error: BytesError) -> MatchingTaskStoreError {
    match error {
        BytesError::Legacy(error) => error,
        BytesError::ConditionFailed { message } => {
            MatchingTaskStoreError::ConditionFailed(message.go_rune_string())
        }
        BytesError::Backend { kind, message } => MatchingTaskStoreError::Backend { kind, message },
        BytesError::MalformedSqlRunId(error) => MatchingTaskStoreError::MalformedSqlMatchingRunId(
            crate::matching_blob::SqlRunIdError::Malformed {
                raw: error.raw.go_rune_string(),
                message: error.message,
            },
        ),
    }
}

fn utf8(error: std::string::FromUtf8Error) -> MatchingTaskStoreError {
    MatchingTaskStoreError::Backend {
        kind: BackendErrorKind::Permanent,
        message: error.to_string(),
    }
}

impl MatchingTaskStore for DynamoMatchingTaskStore {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<ConfigStoreRow>, String> {
        Native::fetch_latest_config(self, row_type)
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> std::result::Result<(), ConfigWriteError> {
        Native::insert_config(self, row_type, row)
    }

    fn get_task_list(&self, key: &TaskListKey) -> legacy::Result<TaskListRecord> {
        Native::get_task_list(self, &key.clone().into())
            .map_err(as_legacy)?
            .try_into()
            .map_err(utf8)
    }

    fn lease(
        &self,
        key: &TaskListKey,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> legacy::Result<TaskListRecord> {
        Native::lease(self, &key.clone().into(), kind, previous_range, now_nanos)
            .map_err(as_legacy)?
            .try_into()
            .map_err(utf8)
    }

    fn update_task_list(
        &self,
        key: &TaskListKey,
        range: i64,
        data: TaskListData,
        now_nanos: i64,
    ) -> legacy::Result<()> {
        Native::update_task_list(self, &key.clone().into(), range, data.into(), now_nanos)
            .map_err(as_legacy)
    }

    fn create_tasks_with_domains(
        &self,
        key: &TaskListKey,
        range: i64,
        now_nanos: i64,
        tasks: &[(Uuid, &AllocatedTask)],
    ) -> legacy::Result<()> {
        let owned = tasks
            .iter()
            .map(|(domain, task)| (*domain, AllocatedTaskBytes::from((*task).clone())))
            .collect::<Vec<_>>();
        let refs = owned
            .iter()
            .map(|(domain, task)| (*domain, task))
            .collect::<Vec<_>>();
        Native::create_tasks_with_domains(self, &key.clone().into(), range, now_nanos, &refs)
            .map_err(as_legacy)
    }

    fn get_tasks(
        &self,
        key: &TaskListKey,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> legacy::Result<Vec<AllocatedTask>> {
        Native::get_tasks(
            self,
            &key.clone().into(),
            read_level,
            max_read_level,
            batch_size,
        )
        .map_err(as_legacy)?
        .into_iter()
        .map(|task| task.try_into().map_err(utf8))
        .collect()
    }

    fn task_list_size(&self, key: &TaskListKey, ack_level: i64) -> legacy::Result<i64> {
        Native::task_list_size(self, &key.clone().into(), ack_level).map_err(as_legacy)
    }

    fn complete_task(&self, key: &TaskListKey, task_id: i64) -> legacy::Result<()> {
        Native::complete_task(self, &key.clone().into(), task_id).map_err(as_legacy)
    }

    fn complete_tasks_less_than(
        &self,
        key: &TaskListKey,
        inclusive_task_id: i64,
        limit: i64,
    ) -> legacy::Result<usize> {
        Native::complete_tasks_less_than(self, &key.clone().into(), inclusive_task_id, limit)
            .map_err(as_legacy)
    }

    fn delete_task_list(&self, key: &TaskListKey, range: i64) -> legacy::Result<()> {
        Native::delete_task_list(self, &key.clone().into(), range).map_err(as_legacy)
    }

    fn list_task_list(
        &self,
        page_size: usize,
        token: Option<&TaskListPageToken>,
    ) -> legacy::Result<ListTaskListPage> {
        self.driver.run(async {
            if page_size == 0 {
                return Err(MatchingTaskStoreError::MissingLimit);
            }
            let after = token.map(|token| {
                (
                    token.domain_id,
                    token.name.as_bytes().to_vec(),
                    token.task_type,
                )
            });
            let mut page = BTreeMap::new();
            let mut start = None;
            loop {
                let (rows, cursor) = self.scan_kind(LIST, start).await.map_err(as_legacy)?;
                for mut row in rows.into_iter().filter(|row| row.contains_key(DATA)) {
                    let queue = decode_key(&mut row).map_err(as_legacy)?;
                    // Legacy maintenance drivers cannot address non-UTF-8 queue names.
                    let Ok(key) = TaskListKey::try_from(&queue) else {
                        continue;
                    };
                    let position = (key.domain_id, queue.name.as_bytes().to_vec(), key.task_type);
                    if after.as_ref().is_some_and(|after| &position <= after) {
                        continue;
                    }
                    let value = decode_list(row).map_err(as_legacy)?;
                    page.insert(
                        position,
                        TaskListListItem {
                            key,
                            range_id: value.range_id,
                            data: value.data.try_into().map_err(utf8)?,
                        },
                    );
                    if page.len() > page_size.saturating_add(1) {
                        page.pop_last();
                    }
                }
                start = cursor;
                if start.is_none() {
                    break;
                }
            }
            let has_more = page.len() > page_size;
            let items = page.into_values().take(page_size).collect::<Vec<_>>();
            let next = items
                .last()
                .filter(|_| has_more)
                .map(|item| TaskListPageToken {
                    shard_id: 0,
                    domain_id: item.key.domain_id,
                    name: item.key.name.clone(),
                    task_type: item.key.task_type,
                });
            Ok(ListTaskListPage { items, next })
        })
    }

    fn get_orphan_tasks(&self, limit: i64) -> legacy::Result<Vec<OrphanTask>> {
        if limit <= 0 {
            return Err(MatchingTaskStoreError::MissingLimit);
        }
        self.driver.run(async {
            let mut output = Vec::new();
            let mut cursor = None;
            let mut phases = HashMap::new();
            let mut active_lists = HashMap::new();
            while output.len() < limit as usize {
                let (rows, start) = self.scan_kind("task", cursor).await.map_err(as_legacy)?;
                for mut row in rows {
                    let pk = get_str(&row, "pk")
                        .map_err(BytesError::from)
                        .map_err(as_legacy)?
                        .to_string();
                    let exists = if let Some(&exists) = active_lists.get(&pk) {
                        exists
                    } else {
                        let exists = match self.get_list(&pk).await {
                            Ok(_) => true,
                            Err(BytesError::Legacy(MatchingTaskStoreError::NotFound)) => false,
                            Err(error) => return Err(as_legacy(error)),
                        };
                        active_lists.insert(pk, exists);
                        exists
                    };
                    if !exists && self.visible(&row, &mut phases).await.map_err(as_legacy)? {
                        let queue = decode_key(&mut row).map_err(as_legacy)?;
                        if let Ok(key) = TaskListKey::try_from(&queue) {
                            output.push(OrphanTask {
                                key,
                                task_id: get_i64(&row, "task_id")
                                    .map_err(BytesError::from)
                                    .map_err(as_legacy)?,
                            });
                            if output.len() == limit as usize {
                                break;
                            }
                        }
                    }
                }
                cursor = start;
                if cursor.is_none() {
                    break;
                }
            }
            Ok(output)
        })
    }
}
