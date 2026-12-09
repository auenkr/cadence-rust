//! Durable byte-preserving Matching task lists and tasks.

use mongodb::{
    bson::{doc, Binary, Document},
    error::{Error as DriverError, ErrorKind},
    sync::{Client, Collection},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{binary, is_duplicate_key, transaction, unique_index, MongoDb};
use crate::{
    matching_blob::{
        decode_task_bytes, decode_task_list_bytes, encode_task_bytes, encode_task_list_bytes,
        BlobEncoding, TaskListData, TaskListDataBytes,
    },
    matching_native_task_store::{
        AllocatedTaskBytes, MatchingTaskStoreBytes, MatchingTaskStoreBytesError as E, Result,
        TaskListKeyBytes, TaskListRecordBytes,
    },
    matching_postgres::outside_runtime,
    matching_task_store::{
        self as legacy, AllocatedTask, BackendErrorKind, ListTaskListPage, MatchingTaskStore,
        MatchingTaskStoreError as LegacyError, OrphanTask, TaskListKey, TaskListListItem,
        TaskListPageToken, TaskListRecord,
    },
};

const TASK_LISTS: &str = "matching_task_lists";
const TASKS: &str = "matching_tasks";
const STICKY_TTL_NANOS: i64 = 86_400_000_000_000;

#[derive(Clone, Serialize, Deserialize)]
struct StoredTaskList {
    #[serde(rename = "_id")]
    key: Document,
    range_id: i64,
    data: Binary,
    data_encoding: String,
}

impl StoredTaskList {
    fn decode(self) -> Result<TaskListRecordBytes> {
        let encoding = BlobEncoding::parse(&self.data_encoding).map_err(blob_error)?;
        let data = encoding.decode(&self.data.bytes).map_err(blob_error)?;
        Ok(TaskListRecordBytes {
            range_id: self.range_id,
            data: decode_task_list_bytes(&data).map_err(blob_error)?,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct StoredTask {
    queue: Document,
    task_id: i64,
    data: Binary,
    data_encoding: String,
}

impl StoredTask {
    fn decode(self) -> Result<AllocatedTaskBytes> {
        let encoding = BlobEncoding::parse(&self.data_encoding).map_err(blob_error)?;
        let data = encoding.decode(&self.data.bytes).map_err(blob_error)?;
        Ok(AllocatedTaskBytes {
            task_id: self.task_id,
            data: decode_task_bytes(&data).map_err(blob_error)?,
        })
    }
}

#[derive(Deserialize)]
struct TaskId {
    task_id: i64,
}

#[derive(Clone)]
pub struct MongoMatchingTaskStore {
    client: Client,
    lists: Collection<StoredTaskList>,
    tasks: Collection<StoredTask>,
    encoding: BlobEncoding,
    config: Option<crate::config_store::ConfigStoreBindings>,
}

impl MongoMatchingTaskStore {
    pub fn open(db: &MongoDb, encoding: BlobEncoding) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            lists: db.database.collection(TASK_LISTS),
            tasks: db.database.collection(TASKS),
            encoding,
            config: None,
        };
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            store
                .tasks
                .create_index(unique_index(
                    "matching_task_key",
                    doc! { "queue": 1, "task_id": 1 },
                ))
                .run()?;
            match db.database.create_collection(TASK_LISTS).run() {
                Ok(()) => Ok(()),
                // Existing task lists use the standard built-in unique _id index.
                Err(error) if matches!(error.kind.as_ref(), ErrorKind::Command(command) if command.code == 48) => {
                    Ok(())
                }
                Err(error) => Err(error.into()),
            }
        })?;
        Ok(store)
    }

    pub fn with_config_store(mut self, config: crate::config_store::ConfigStoreBindings) -> Self {
        self.config = Some(config);
        self
    }

    fn task_list(&self, id: &Document) -> Result<Option<StoredTaskList>> {
        self.lists
            .find_one(doc! { "_id": id })
            .run()
            .map_err(driver_error)
    }

    fn list_blob(&self, data: &TaskListDataBytes) -> Result<Binary> {
        self.encoding
            .encode(&encode_task_list_bytes(data))
            .map(binary)
            .map_err(blob_error)
    }
}

impl MatchingTaskStore for MongoMatchingTaskStore {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<crate::config_store::ConfigStoreRow>, String> {
        MatchingTaskStoreBytes::fetch_latest_config(self, row_type)
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &crate::config_store::ConfigStoreRow,
    ) -> std::result::Result<(), crate::config_store::ConfigWriteError> {
        MatchingTaskStoreBytes::insert_config(self, row_type, row)
    }

    fn get_task_list(&self, key: &TaskListKey) -> legacy::Result<TaskListRecord> {
        MatchingTaskStoreBytes::get_task_list(self, &key.clone().into())
            .map_err(legacy_error)?
            .try_into()
            .map_err(legacy_blob_error)
    }

    fn lease(
        &self,
        key: &TaskListKey,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> legacy::Result<TaskListRecord> {
        MatchingTaskStoreBytes::lease(self, &key.clone().into(), kind, previous_range, now_nanos)
            .map_err(legacy_error)?
            .try_into()
            .map_err(legacy_blob_error)
    }

    fn update_task_list(
        &self,
        key: &TaskListKey,
        range: i64,
        data: TaskListData,
        now_nanos: i64,
    ) -> legacy::Result<()> {
        MatchingTaskStoreBytes::update_task_list(
            self,
            &key.clone().into(),
            range,
            data.into(),
            now_nanos,
        )
        .map_err(legacy_error)
    }

    fn create_tasks_with_domains(
        &self,
        key: &TaskListKey,
        range: i64,
        now_nanos: i64,
        tasks: &[(Uuid, &AllocatedTask)],
    ) -> legacy::Result<()> {
        let tasks: Vec<_> = tasks
            .iter()
            .map(|(domain, task)| (*domain, AllocatedTaskBytes::from((*task).clone())))
            .collect();
        let tasks: Vec<_> = tasks.iter().map(|(domain, task)| (*domain, task)).collect();
        MatchingTaskStoreBytes::create_tasks_with_domains(
            self,
            &key.clone().into(),
            range,
            now_nanos,
            &tasks,
        )
        .map_err(legacy_error)
    }

    fn get_tasks(
        &self,
        key: &TaskListKey,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> legacy::Result<Vec<AllocatedTask>> {
        MatchingTaskStoreBytes::get_tasks(
            self,
            &key.clone().into(),
            read_level,
            max_read_level,
            batch_size,
        )
        .map_err(legacy_error)?
        .into_iter()
        .map(|row| row.try_into().map_err(legacy_blob_error))
        .collect()
    }

    fn task_list_size(&self, key: &TaskListKey, ack_level: i64) -> legacy::Result<i64> {
        MatchingTaskStoreBytes::task_list_size(self, &key.clone().into(), ack_level)
            .map_err(legacy_error)
    }

    fn complete_task(&self, key: &TaskListKey, task_id: i64) -> legacy::Result<()> {
        MatchingTaskStoreBytes::complete_task(self, &key.clone().into(), task_id)
            .map_err(legacy_error)
    }

    fn complete_tasks_less_than(
        &self,
        key: &TaskListKey,
        inclusive_task_id: i64,
        limit: i64,
    ) -> legacy::Result<usize> {
        MatchingTaskStoreBytes::complete_tasks_less_than(
            self,
            &key.clone().into(),
            inclusive_task_id,
            limit,
        )
        .map_err(legacy_error)
    }

    fn delete_task_list(&self, key: &TaskListKey, range: i64) -> legacy::Result<()> {
        MatchingTaskStoreBytes::delete_task_list(self, &key.clone().into(), range)
            .map_err(legacy_error)
    }

    fn list_task_list(
        &self,
        page_size: usize,
        token: Option<&TaskListPageToken>,
    ) -> legacy::Result<ListTaskListPage> {
        if page_size == 0 {
            return Err(LegacyError::MissingLimit);
        }
        let query = token.map_or_else(Document::new, |token| {
            let key = TaskListKeyBytes {
                domain_id: token.domain_id,
                name: token.name.clone().into(),
                task_type: token.task_type,
            };
            doc! { "_id": { "$gt": queue_key(&key, key.domain_id) } }
        });
        outside_runtime(|| {
            let rows = self
                .lists
                .find(query)
                .sort(doc! { "_id": 1 })
                .run()
                .map_err(|error| legacy_error(driver_error(error)))?;
            let mut items = Vec::new();
            let mut next = None;
            for row in rows {
                let row = row.map_err(|error| legacy_error(driver_error(error)))?;
                let Some(key) = legacy_key(&row.key)? else {
                    continue;
                };
                if items.len() == page_size {
                    next = items
                        .last()
                        .map(|item: &TaskListListItem| TaskListPageToken {
                            shard_id: 0,
                            domain_id: item.key.domain_id,
                            name: item.key.name.clone(),
                            task_type: item.key.task_type,
                        });
                    break;
                }
                let row: TaskListRecord = row
                    .decode()
                    .map_err(legacy_error)?
                    .try_into()
                    .map_err(legacy_blob_error)?;
                items.push(TaskListListItem {
                    key,
                    range_id: row.range_id,
                    data: row.data,
                });
            }
            Ok(ListTaskListPage { items, next })
        })
    }

    fn get_orphan_tasks(&self, limit: i64) -> legacy::Result<Vec<OrphanTask>> {
        if limit <= 0 {
            return Err(LegacyError::MissingLimit);
        }
        outside_runtime(|| {
            let rows = self.tasks.aggregate([
                doc! { "$lookup": { "from": TASK_LISTS, "localField": "queue", "foreignField": "_id", "as": "list" } },
                doc! { "$match": { "list.0": { "$exists": false } } },
                doc! { "$project": { "_id": 0, "queue": 1, "task_id": 1 } },
            ]).run().map_err(|error| legacy_error(driver_error(error)))?;
            let mut tasks = Vec::new();
            for row in rows {
                let row = row.map_err(|error| legacy_error(driver_error(error)))?;
                if let Some(key) =
                    legacy_key(row.get_document("queue").map_err(legacy_blob_error)?)?
                {
                    tasks.push(OrphanTask {
                        key,
                        task_id: row.get_i64("task_id").map_err(legacy_blob_error)?,
                    });
                }
                if tasks.len() as i64 >= limit {
                    break;
                }
            }
            Ok(tasks)
        })
    }
}

fn legacy_key(key: &Document) -> legacy::Result<Option<TaskListKey>> {
    let name = key.get_binary_generic("name").map_err(legacy_blob_error)?;
    // The legacy Worker interface cannot represent arbitrary Go string bytes.
    let Ok(name) = std::str::from_utf8(name) else {
        return Ok(None);
    };
    let domain = key
        .get_binary_generic("domain_id")
        .map_err(legacy_blob_error)?;
    Ok(Some(TaskListKey {
        domain_id: Uuid::from_slice(domain).map_err(legacy_blob_error)?,
        name: name.into(),
        task_type: key.get_i32("task_type").map_err(legacy_blob_error)?,
    }))
}

fn legacy_error(error: E) -> LegacyError {
    match error {
        E::Legacy(error) => error,
        E::Backend { kind, message } => LegacyError::Backend { kind, message },
        E::ConditionFailed { message } => {
            LegacyError::ConditionFailed(String::from_utf8_lossy(message.as_bytes()).into_owned())
        }
        error => LegacyError::BackendConfiguration(error.to_string()),
    }
}

fn legacy_blob_error(error: impl std::fmt::Display) -> LegacyError {
    LegacyError::BackendSchema(error.to_string())
}

fn queue_key(key: &TaskListKeyBytes, domain_id: Uuid) -> Document {
    doc! {
        "domain_id": binary(domain_id.as_bytes().to_vec()),
        "name": binary(key.name.as_bytes().to_vec()),
        "task_type": key.task_type,
    }
}

fn blob_error(error: impl std::fmt::Display) -> E {
    LegacyError::BackendSchema(error.to_string()).into()
}

fn condition_failure() -> E {
    LegacyError::ConditionFailed("task list range ID changed or task list does not exist".into())
        .into()
}

fn driver_error(error: DriverError) -> E {
    if let Some(LegacyError::ConditionFailed(message)) = error.get_custom::<LegacyError>() {
        return LegacyError::ConditionFailed(message.clone()).into();
    }
    let kind = match error.kind.as_ref() {
        ErrorKind::ServerSelection { .. } => BackendErrorKind::DbUnavailable,
        ErrorKind::Io(_) => BackendErrorKind::Timeout,
        ErrorKind::Command(command) if command.code == 50 => BackendErrorKind::Timeout,
        _ if error.contains_label("UnknownTransactionCommitResult") => BackendErrorKind::Timeout,
        _ => BackendErrorKind::Internal,
    };
    E::Backend {
        kind,
        message: error.to_string(),
    }
}

impl MatchingTaskStoreBytes for MongoMatchingTaskStore {
    fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> std::result::Result<Option<crate::config_store::ConfigStoreRow>, String> {
        let (fetch, _) = self
            .config
            .as_ref()
            .ok_or_else(|| "MongoDB cluster configuration store is unavailable".to_owned())?;
        fetch(row_type)
    }

    fn insert_config(
        &self,
        row_type: i32,
        row: &crate::config_store::ConfigStoreRow,
    ) -> std::result::Result<(), crate::config_store::ConfigWriteError> {
        let (_, insert) = self.config.as_ref().ok_or_else(|| {
            crate::config_store::ConfigWriteError::Other(
                "MongoDB cluster configuration store is unavailable".into(),
            )
        })?;
        insert(row_type, row)
    }

    fn get_task_list(&self, key: &TaskListKeyBytes) -> Result<TaskListRecordBytes> {
        outside_runtime(|| {
            self.task_list(&queue_key(key, key.domain_id))?
                .ok_or(LegacyError::NotFound)?
                .decode()
        })
    }

    fn lease(
        &self,
        key: &TaskListKeyBytes,
        kind: i16,
        previous_range: i64,
        now_nanos: i64,
    ) -> Result<TaskListRecordBytes> {
        outside_runtime(|| {
            let id = queue_key(key, key.domain_id);
            let stored = match self.task_list(&id)? {
                Some(row) => row,
                None if previous_range > 0 => return Err(E::lease_renewal(key, 0)),
                None => {
                    let data = TaskListDataBytes {
                        kind,
                        last_updated_nanos: now_nanos,
                        ..Default::default()
                    };
                    let row = StoredTaskList {
                        key: id,
                        range_id: 1,
                        data: self.list_blob(&data)?,
                        data_encoding: self.encoding.as_str().into(),
                    };
                    return match self.lists.insert_one(row).run() {
                        Ok(_) => Ok(TaskListRecordBytes { range_id: 1, data }),
                        Err(error) if is_duplicate_key(&error) => Err(condition_failure()),
                        Err(error) => Err(driver_error(error)),
                    };
                }
            };
            let old_blob = stored.data.clone();
            let old_encoding = stored.data_encoding.clone();
            let mut current = stored.decode()?;
            if previous_range > 0 && current.range_id != previous_range {
                return Err(E::lease_renewal(key, current.range_id));
            }
            let expected_range = current.range_id;
            current.range_id = current.range_id.wrapping_add(1);
            current.data.last_updated_nanos = now_nanos;
            let updated = self
                .lists
                .update_one(
                    doc! {
                        "_id": id, "range_id": expected_range, "data": old_blob,
                        "data_encoding": old_encoding,
                    },
                    doc! { "$set": {
                        "range_id": current.range_id,
                        "data": self.list_blob(&current.data)?,
                        "data_encoding": self.encoding.as_str(),
                    } },
                )
                .run()
                .map_err(driver_error)?;
            if updated.matched_count != 1 {
                return Err(condition_failure());
            }
            current.data.kind = kind;
            Ok(current)
        })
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
            now_nanos.wrapping_add(STICKY_TTL_NANOS)
        } else {
            0
        };
        let data = self.list_blob(&data)?;
        outside_runtime(|| {
            let result = self
                .lists
                .update_one(
                    doc! { "_id": queue_key(key, key.domain_id), "range_id": range },
                    doc! { "$set": { "data": data, "data_encoding": self.encoding.as_str() } },
                )
                .run()
                .map_err(driver_error)?;
            if result.matched_count == 1 {
                Ok(())
            } else {
                Err(condition_failure())
            }
        })
    }

    fn create_tasks_with_domains(
        &self,
        key: &TaskListKeyBytes,
        range: i64,
        now_nanos: i64,
        tasks: &[(Uuid, &AllocatedTaskBytes)],
    ) -> Result<()> {
        let documents = tasks
            .iter()
            .map(|(domain, task)| {
                let mut data = task.data.for_sql()?;
                data.created_nanos = now_nanos;
                let data = encode_task_bytes(&data).map_err(LegacyError::BackendConfiguration)?;
                Ok(StoredTask {
                    queue: queue_key(key, *domain),
                    task_id: task.task_id,
                    data: binary(self.encoding.encode(&data).map_err(blob_error)?),
                    data_encoding: self.encoding.as_str().into(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let list = queue_key(key, key.domain_id);
        outside_runtime(|| {
            transaction(&self.client, |session| {
                // Acquire a real document write lock so the range fence is
                // enforced even when a lease renewal races the task insert.
                let fenced = self
                    .lists
                    .update_one(
                        doc! { "_id": &list, "range_id": range },
                        doc! { "$inc": { "write_version": 1_i64 } },
                    )
                    .session(&mut *session)
                    .run()?;
                if fenced.matched_count != 1 {
                    return Err(DriverError::custom(LegacyError::ConditionFailed(
                        "task list range ID changed or task list does not exist".into(),
                    )));
                }
                if !documents.is_empty() {
                    self.tasks.insert_many(&documents).session(session).run()?;
                }
                Ok(())
            })
            .map_err(driver_error)
        })
    }

    fn get_tasks(
        &self,
        key: &TaskListKeyBytes,
        read_level: i64,
        max_read_level: i64,
        batch_size: i64,
    ) -> Result<Vec<AllocatedTaskBytes>> {
        if batch_size <= 0 {
            return Ok(Vec::new());
        }
        outside_runtime(|| {
            self.tasks
                .find(doc! {
                    "queue": queue_key(key, key.domain_id),
                    "task_id": { "$gt": read_level, "$lte": max_read_level },
                })
                .sort(doc! { "task_id": 1 })
                .limit(batch_size)
                .run()
                .map_err(driver_error)?
                .map(|row| row.map_err(driver_error)?.decode())
                .collect()
        })
    }

    fn task_list_size(&self, key: &TaskListKeyBytes, ack_level: i64) -> Result<i64> {
        outside_runtime(|| {
            let count = self
                .tasks
                .count_documents(doc! {
                    "queue": queue_key(key, key.domain_id),
                    "task_id": { "$gt": ack_level },
                })
                .run()
                .map_err(driver_error)?;
            i64::try_from(count).map_err(blob_error)
        })
    }

    fn complete_task(&self, key: &TaskListKeyBytes, task_id: i64) -> Result<()> {
        outside_runtime(|| {
            self.tasks
                .delete_one(doc! {
                    "queue": queue_key(key, key.domain_id),
                    "task_id": task_id,
                })
                .run()
                .map_err(driver_error)?;
            Ok(())
        })
    }

    fn complete_tasks_less_than(
        &self,
        key: &TaskListKeyBytes,
        inclusive_task_id: i64,
        limit: i64,
    ) -> Result<usize> {
        if limit <= 0 {
            return Err(LegacyError::MissingLimit.into());
        }
        let queue = queue_key(key, key.domain_id);
        outside_runtime(|| {
            let count = transaction(&self.client, |session| {
                let mut cursor = self
                    .tasks
                    .clone_with_type::<TaskId>()
                    .find(doc! { "queue": &queue, "task_id": { "$lte": inclusive_task_id } })
                    .projection(doc! { "_id": 0, "task_id": 1 })
                    .sort(doc! { "task_id": 1 })
                    .limit(limit)
                    .session(&mut *session)
                    .run()?;
                let ids = cursor
                    .iter(&mut *session)
                    .map(|row| row.map(|task| task.task_id))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                if ids.is_empty() {
                    return Ok(0);
                }
                self.tasks
                    .delete_many(doc! { "queue": &queue, "task_id": { "$in": ids } })
                    .session(session)
                    .run()
                    .map(|result| result.deleted_count)
            })
            .map_err(driver_error)?;
            usize::try_from(count).map_err(blob_error)
        })
    }

    fn delete_task_list(&self, key: &TaskListKeyBytes, range: i64) -> Result<()> {
        outside_runtime(|| {
            let result = self
                .lists
                .delete_one(doc! {
                    "_id": queue_key(key, key.domain_id), "range_id": range,
                })
                .run()
                .map_err(driver_error)?;
            if result.deleted_count == 1 {
                Ok(())
            } else {
                Err(LegacyError::DeleteCount(0).into())
            }
        })
    }
}
