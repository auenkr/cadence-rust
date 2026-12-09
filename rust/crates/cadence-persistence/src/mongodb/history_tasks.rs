//! Immediate and scheduled History task queues. Writes share the shard range
//! fence used by execution mutations.

use std::collections::BTreeMap;

use mongodb::{
    bson::{doc, Binary, Document},
    sync::{Client, ClientSession, Collection},
};
use serde::{Deserialize, Serialize};

use super::{
    binary, blocking, history_driver_error, transaction, unique_index, MongoDb, MongoShardStore,
};
use crate::{
    history_contract::{
        CreateHistoryTasksRequest, DataBlob, HistoryTaskCategory, PersistenceError as E, Task,
    },
    history_task_sql::{HistoryTaskPage, HistoryTaskQuery},
    matching_postgres::outside_runtime,
};

#[derive(Clone, Serialize, Deserialize)]
struct TaskDocument {
    shard_id: i32,
    category_id: i32,
    timestamp_key: i64,
    task_id: i64,
    task_type: i32,
    visibility_nanos: i64,
    data: Binary,
    data_encoding: String,
}

impl TaskDocument {
    fn into_task(self) -> Task {
        Task {
            visibility_timestamp_unix_nanos: self.visibility_nanos,
            task_type: self.task_type,
            task_id: self.task_id,
            data: DataBlob {
                data: self.data.bytes,
                encoding: self.data_encoding,
            },
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    timestamp_key: i64,
    task_id: i64,
}

#[derive(Clone)]
pub struct MongoHistoryTaskStore {
    client: Client,
    tasks: Collection<TaskDocument>,
    shards: MongoShardStore,
}

impl MongoHistoryTaskStore {
    pub fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            tasks: db.database.collection("history_tasks"),
            shards: MongoShardStore::new(db),
        };
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            store
                .tasks
                .create_index(unique_index(
                    "history_task_key",
                    doc! { "shard_id": 1, "category_id": 1, "timestamp_key": 1, "task_id": 1 },
                ))
                .run()?;
            Ok(())
        })?;
        Ok(store)
    }

    pub async fn create_history_tasks(&self, request: CreateHistoryTasksRequest) -> Result<(), E> {
        self.insert_tasks(
            request.shard_id,
            Some(request.range_id),
            request.tasks_by_category,
        )
        .await
    }

    pub(super) async fn insert_tasks(
        &self,
        shard_id: i32,
        range_id: Option<i64>,
        tasks_by_category: BTreeMap<HistoryTaskCategory, Vec<Task>>,
    ) -> Result<(), E> {
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    if let Some(range) = range_id {
                        store.shards.lock_range(shard_id, range, session)?;
                    }
                    store.write_tasks(shard_id, &tasks_by_category, session)
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub(super) fn write_tasks(
        &self,
        shard_id: i32,
        tasks_by_category: &BTreeMap<HistoryTaskCategory, Vec<Task>>,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<()> {
        for (category, tasks) in tasks_by_category {
            let scheduled = is_scheduled(category).map_err(mongodb::error::Error::custom)?;
            for task in tasks {
                let row = TaskDocument {
                    shard_id,
                    category_id: category.category_id,
                    timestamp_key: if scheduled {
                        task.visibility_timestamp_unix_nanos
                    } else {
                        0
                    },
                    task_id: task.task_id,
                    task_type: task.task_type,
                    visibility_nanos: task.visibility_timestamp_unix_nanos,
                    data: binary(task.data.data.clone()),
                    data_encoding: task.data.encoding.clone(),
                };
                let key = task_key(shard_id, row.category_id, row.timestamp_key, row.task_id);
                self.tasks
                    .replace_one(key, row)
                    .upsert(true)
                    .session(&mut *session)
                    .run()?;
            }
        }
        Ok(())
    }

    pub async fn get_page(&self, request: HistoryTaskQuery) -> Result<HistoryTaskPage, E> {
        let scheduled = is_scheduled(&request.category)?;
        if request.page_size <= 0 {
            return Ok(HistoryTaskPage::default());
        }
        let mut filter = read_range(&request, scheduled);
        if !request.next_page_token.is_empty() {
            let cursor: Cursor =
                serde_json::from_slice(&request.next_page_token).map_err(|_| {
                    E::InvalidPersistenceRequest("invalid history task page token".into())
                })?;
            filter.extend(doc! { "$or": [
                { "timestamp_key": { "$gt": cursor.timestamp_key } },
                { "timestamp_key": cursor.timestamp_key, "task_id": { "$gt": cursor.task_id } },
            ] });
        }
        let tasks = self.tasks.clone();
        blocking(
            move || {
                let mut rows = tasks
                    .find(filter)
                    .sort(doc! { "timestamp_key": 1, "task_id": 1 })
                    .limit(i64::from(request.page_size) + 1)
                    .run()
                    .map_err(history_driver_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(history_driver_error)?;
                let next_page_token = if rows.len() > request.page_size as usize {
                    rows.pop();
                    let last = &rows[rows.len() - 1];
                    serde_json::to_vec(&Cursor {
                        timestamp_key: last.timestamp_key,
                        task_id: last.task_id,
                    })
                    .map_err(internal)?
                } else {
                    Vec::new()
                };
                Ok(HistoryTaskPage {
                    tasks: rows.into_iter().map(TaskDocument::into_task).collect(),
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }

    pub async fn complete(
        &self,
        shard_id: i32,
        category: HistoryTaskCategory,
        task_id: i64,
        visibility_nanos: i64,
    ) -> Result<(), E> {
        let timestamp = if is_scheduled(&category)? {
            visibility_nanos
        } else {
            0
        };
        let tasks = self.tasks.clone();
        let key = task_key(shard_id, category.category_id, timestamp, task_id);
        blocking(
            move || {
                tasks.delete_one(key).run().map_err(history_driver_error)?;
                Ok(())
            },
            internal,
        )
        .await
    }

    pub async fn complete_batch(
        &self,
        shard_id: i32,
        category: HistoryTaskCategory,
        keys: Vec<(i64, i64)>,
    ) -> Result<(), E> {
        let scheduled = is_scheduled(&category)?;
        if keys.is_empty() {
            return Ok(());
        }
        let alternatives = keys
            .into_iter()
            .map(|(task_id, visibility_nanos)| {
                let timestamp = if scheduled { visibility_nanos } else { 0 };
                doc! { "timestamp_key": timestamp, "task_id": task_id }
            })
            .collect::<Vec<_>>();
        let filter =
            doc! { "shard_id": shard_id, "category_id": category.category_id, "$or": alternatives };
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .tasks
                        .delete_many(filter.clone())
                        .session(session)
                        .run()?;
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn range_complete(&self, request: HistoryTaskQuery) -> Result<u64, E> {
        let scheduled = is_scheduled(&request.category)?;
        let mut filter = read_range(&request, scheduled);
        if request.category.category_id == 3 {
            filter.insert("task_id", doc! { "$lt": request.max_task_id });
        }
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    if request.page_size > 0 {
                        return store.delete_page(&filter, request.page_size, session);
                    }
                    store
                        .tasks
                        .delete_many(filter.clone())
                        .session(session)
                        .run()
                        .map(|result| result.deleted_count)
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    fn delete_page(
        &self,
        filter: &Document,
        page_size: i32,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<u64> {
        let mut cursor = self
            .tasks
            .clone_with_type::<Document>()
            .find(filter.clone())
            .projection(doc! { "_id": 1 })
            .sort(doc! { "timestamp_key": 1, "task_id": 1 })
            .limit(i64::from(page_size))
            .session(&mut *session)
            .run()?;
        let ids = cursor
            .iter(&mut *session)
            .map(|row| {
                row?.remove("_id").ok_or_else(|| {
                    mongodb::error::Error::custom(E::InternalDataInconsistency(
                        "history task is missing _id".into(),
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if ids.is_empty() {
            return Ok(0);
        }
        self.tasks
            .delete_many(doc! { "_id": { "$in": ids } })
            .session(session)
            .run()
            .map(|result| result.deleted_count)
    }
}

fn task_key(shard_id: i32, category_id: i32, timestamp_key: i64, task_id: i64) -> Document {
    doc! {
        "shard_id": shard_id, "category_id": category_id,
        "timestamp_key": timestamp_key, "task_id": task_id,
    }
}

fn read_range(query: &HistoryTaskQuery, scheduled: bool) -> Document {
    let mut filter = doc! { "shard_id": query.shard_id, "category_id": query.category.category_id };
    if scheduled {
        filter.insert(
            "timestamp_key",
            doc! {
                "$gte": query.min_timestamp_unix_nanos, "$lt": query.max_timestamp_unix_nanos,
            },
        );
    } else {
        filter.insert("timestamp_key", 0_i64);
        filter.insert(
            "task_id",
            doc! { "$gte": query.min_task_id, "$lt": query.max_task_id },
        );
    }
    filter
}

fn is_scheduled(category: &HistoryTaskCategory) -> Result<bool, E> {
    match (category.category_type, category.category_id) {
        (2, 2) => Ok(true),
        (1, 1 | 3 | 4) => Ok(false),
        _ => Err(E::InvalidArgument(format!(
            "Unknown task category: {category:?}"
        ))),
    }
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
