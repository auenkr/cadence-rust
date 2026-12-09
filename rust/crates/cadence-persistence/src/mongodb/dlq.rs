//! Replication dead-letter queues partitioned by source cluster and shard.

use mongodb::{
    bson::{doc, Binary, Document},
    sync::{Client, Collection},
};
use serde::{Deserialize, Serialize};

use super::{
    binary, blocking, history_driver_error, is_duplicate_key, transaction, unique_index, MongoDb,
};
use crate::{
    history_contract::{PersistenceError as E, ReplicationTask},
    history_sql::{decode_history_node_page_token, encode_history_node_page_token},
    history_task_sql::{ReplicationDlqPage, ReplicationDlqQuery},
    matching_postgres::outside_runtime,
    sqlblobs::{replication_task_from_struct, replication_task_to_struct, Encoding},
};

#[derive(Clone, Serialize, Deserialize)]
struct DlqRow {
    source_cluster: String,
    shard_id: i32,
    task_id: i64,
    data: Binary,
    encoding: String,
}

impl DlqRow {
    fn into_task(self) -> Result<ReplicationTask, E> {
        let payload = Encoding::parse(&self.encoding)
            .and_then(|encoding| encoding.decode(&self.data.bytes))
            .map_err(internal)?;
        let mut task = replication_task_from_struct(&payload).map_err(internal)?;
        task.task_id = self.task_id;
        Ok(task)
    }
}

#[derive(Clone)]
pub struct MongoReplicationDlqStore {
    client: Client,
    rows: Collection<DlqRow>,
    encoding: Encoding,
}

impl MongoReplicationDlqStore {
    pub fn open(db: &MongoDb, encoding: Encoding) -> anyhow::Result<Self> {
        let rows = db.database.collection("replication_dlq");
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            rows.create_index(unique_index(
                "replication_dlq_key",
                doc! { "source_cluster": 1, "shard_id": 1, "task_id": 1 },
            ))
            .run()?;
            Ok(())
        })?;
        Ok(Self {
            client: db.client.clone(),
            rows,
            encoding,
        })
    }

    pub async fn put(
        &self,
        shard_id: i32,
        source_cluster: String,
        mut task: ReplicationTask,
    ) -> Result<(), E> {
        task.event_store_version = 2;
        task.new_run_event_store_version = 2;
        let payload = replication_task_to_struct(&task).map_err(internal)?;
        let data = self.encoding.encode(&payload).map_err(internal)?;
        let row = DlqRow {
            source_cluster,
            shard_id,
            task_id: task.task_id,
            data: binary(data),
            encoding: self.encoding.as_str().to_owned(),
        };
        let rows = self.rows.clone();
        blocking(
            move || match rows.insert_one(row).run() {
                Ok(_) => Ok(()),
                Err(error) if is_duplicate_key(&error) => Ok(()),
                Err(error) => Err(history_driver_error(error)),
            },
            internal,
        )
        .await
    }

    pub async fn count(&self, shard_id: i32, source_cluster: String) -> Result<i64, E> {
        let rows = self.rows.clone();
        blocking(
            move || {
                let count = rows
                    .count_documents(partition(shard_id, &source_cluster))
                    .run()
                    .map_err(history_driver_error)?;
                i64::try_from(count).map_err(internal)
            },
            internal,
        )
        .await
    }

    pub async fn get_page(&self, request: ReplicationDlqQuery) -> Result<ReplicationDlqPage, E> {
        if request.read_level > request.max_read_level {
            return Err(E::InvalidArgument(
                "ReadLevel cannot be higher than MaxReadLevel".into(),
            ));
        }
        if request.page_size <= 0 {
            return Ok(ReplicationDlqPage::default());
        }
        let mut min = request.read_level;
        if !request.next_page_token.is_empty() {
            min = min.max(
                decode_history_node_page_token(&request.next_page_token)
                    .map_err(|error| E::InvalidPersistenceRequest(error.to_string()))?,
            );
        }
        let mut filter = partition(request.shard_id, &request.source_cluster);
        filter.insert(
            "task_id",
            doc! { "$gte": min, "$lt": request.max_read_level },
        );
        let rows = self.rows.clone();
        blocking(
            move || {
                let mut page = rows
                    .find(filter)
                    .sort(doc! { "task_id": 1 })
                    .limit(i64::from(request.page_size) + 1)
                    .run()
                    .map_err(history_driver_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(history_driver_error)?;
                let next_page_token = if page.len() > request.page_size as usize {
                    page.pop();
                    encode_history_node_page_token(page[page.len() - 1].task_id + 1)
                } else {
                    Vec::new()
                };
                let tasks = page
                    .into_iter()
                    .map(DlqRow::into_task)
                    .collect::<Result<_, _>>()?;
                Ok(ReplicationDlqPage {
                    tasks,
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }

    pub async fn delete(
        &self,
        shard_id: i32,
        source_cluster: String,
        task_id: i64,
    ) -> Result<(), E> {
        let mut filter = partition(shard_id, &source_cluster);
        filter.insert("task_id", task_id);
        let rows = self.rows.clone();
        blocking(
            move || {
                rows.delete_one(filter)
                    .run()
                    .map(|_| ())
                    .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn range_delete(
        &self,
        shard_id: i32,
        source_cluster: String,
        inclusive_min: i64,
        exclusive_max: i64,
        page_size: i32,
    ) -> Result<u64, E> {
        self.delete_matching(
            shard_id,
            source_cluster,
            doc! { "$gte": inclusive_min, "$lt": exclusive_max },
            page_size,
        )
        .await
    }

    pub(super) async fn range_delete_through(
        &self,
        shard_id: i32,
        source_cluster: String,
        inclusive_max: i64,
        page_size: i32,
    ) -> Result<u64, E> {
        self.delete_matching(
            shard_id,
            source_cluster,
            doc! { "$lte": inclusive_max },
            page_size,
        )
        .await
    }

    async fn delete_matching(
        &self,
        shard_id: i32,
        source_cluster: String,
        bounds: Document,
        page_size: i32,
    ) -> Result<u64, E> {
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    let mut filter = partition(shard_id, &source_cluster);
                    filter.insert("task_id", &bounds);
                    if page_size > 0 {
                        let mut cursor = store
                            .rows
                            .clone_with_type::<Document>()
                            .find(filter.clone())
                            .projection(doc! { "_id": 0, "task_id": 1 })
                            .sort(doc! { "task_id": 1 })
                            .limit(i64::from(page_size))
                            .session(&mut *session)
                            .run()?;
                        let ids = cursor
                            .iter(&mut *session)
                            .map(|row| {
                                row?.get_i64("task_id").map_err(|error| {
                                    mongodb::error::Error::custom(E::InternalDataInconsistency(
                                        error.to_string(),
                                    ))
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        if ids.is_empty() {
                            return Ok(0);
                        }
                        filter.insert("task_id", doc! { "$in": ids });
                    }
                    store
                        .rows
                        .delete_many(filter)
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
}

fn partition(shard_id: i32, source_cluster: &str) -> Document {
    doc! { "shard_id": shard_id, "source_cluster": source_cluster }
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
