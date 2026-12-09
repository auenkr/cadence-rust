//! Per-domain History task DLQ and acknowledgements.

use mongodb::{
    bson::{doc, Binary, DateTime, Document},
    sync::Collection,
};
use serde::{Deserialize, Serialize};

use super::{binary, blocking, history_driver_error, is_duplicate_key, unique_index, MongoDb};
use crate::{
    history_contract::{DataBlob, PersistenceError as E},
    history_task_dlq_cassandra::{DlqAck, DlqKey, DlqPartition, DlqTask, DlqTaskWrite},
    matching_postgres::outside_runtime,
};

#[derive(Clone, Serialize, Deserialize)]
struct DeadLetter {
    partition: Document,
    key: Document,
    workflow_id: String,
    run_id: String,
    version: i64,
    payload: Binary,
    encoding: String,
    created_at: DateTime,
}

#[derive(Clone, Deserialize)]
struct Acknowledgement {
    #[serde(rename = "_id")]
    partition: Document,
    key: Document,
}

#[derive(Clone)]
pub struct MongoHistoryTaskDlqStore {
    tasks: Collection<DeadLetter>,
    acks: Collection<Acknowledgement>,
}

impl MongoHistoryTaskDlqStore {
    pub fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let tasks = db.database.collection("history_task_dlq");
        let acks = db.database.collection("history_task_dlq_ack_level");
        outside_runtime(|| -> anyhow::Result<()> {
            tasks
                .create_index(unique_index(
                    "history_dlq_key",
                    doc! { "partition": 1, "key": 1 },
                ))
                .run()?;
            acks.create_index(unique_index("history_dlq_ack_key",
                doc! { "_id.shard_id": 1, "_id.domain_id": 1, "_id.scope": 1, "_id.name": 1, "_id.category": 1 }))
                .run()?;
            Ok(())
        })?;
        Ok(Self { tasks, acks })
    }

    pub async fn insert_task(
        &self,
        partition: DlqPartition<'_>,
        row: DlqTaskWrite<'_>,
    ) -> Result<(), E> {
        let row = DeadLetter {
            partition: partition_key(partition),
            key: encode_key(row.task.key),
            workflow_id: row.workflow_id.to_owned(),
            run_id: row.run_id.to_owned(),
            version: row.version,
            payload: binary(row.task.payload.data),
            encoding: row.task.payload.encoding,
            created_at: DateTime::now(),
        };
        let rows = self.tasks.clone();
        blocking(
            move || {
                rows.replace_one(doc! { "partition": &row.partition, "key": &row.key }, &row)
                    .upsert(true)
                    .run()
                    .map(|_| ())
                    .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn read_tasks(
        &self,
        partition: DlqPartition<'_>,
        min: DlqKey,
        max: DlqKey,
        page_size: i32,
        token: &[u8],
    ) -> Result<(Vec<DlqTask>, Vec<u8>), E> {
        if page_size <= 0 {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut bounds = doc! { "$gte": encode_key(min), "$lt": encode_key(max) };
        if !token.is_empty() {
            let (scheduled_nanos, task_id) = serde_json::from_slice(token).map_err(|error| {
                E::InvalidPersistenceRequest(format!(
                    "invalid History task DLQ page token: {error}"
                ))
            })?;
            bounds.insert(
                "$gt",
                encode_key(DlqKey {
                    scheduled_nanos,
                    task_id,
                }),
            );
        }
        let filter = doc! { "partition": partition_key(partition), "key": bounds };
        let rows = self.tasks.clone();
        blocking(
            move || {
                let mut rows = rows
                    .find(filter)
                    .sort(doc! { "key": 1 })
                    .limit(i64::from(page_size) + 1)
                    .run()
                    .map_err(history_driver_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(history_driver_error)?;
                let next = if rows.len() > page_size as usize {
                    rows.pop();
                    let key = decode_key(&rows[rows.len() - 1].key)?;
                    serde_json::to_vec(&(key.scheduled_nanos, key.task_id)).map_err(internal)?
                } else {
                    Vec::new()
                };
                let tasks = rows
                    .into_iter()
                    .map(|row| {
                        Ok(DlqTask {
                            key: decode_key(&row.key)?,
                            payload: DataBlob {
                                data: row.payload.bytes,
                                encoding: row.encoding,
                            },
                        })
                    })
                    .collect::<Result<_, E>>()?;
                Ok((tasks, next))
            },
            internal,
        )
        .await
    }

    pub async fn delete_tasks(&self, partition: DlqPartition<'_>, max: DlqKey) -> Result<(), E> {
        let filter =
            doc! { "partition": partition_key(partition), "key": { "$lt": encode_key(max) } };
        let rows = self.tasks.clone();
        blocking(
            move || {
                rows.delete_many(filter)
                    .run()
                    .map(|_| ())
                    .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn read_acks(
        &self,
        shard_id: i32,
        domain_id: &str,
        scope: &str,
        name: &str,
    ) -> Result<Vec<DlqAck>, E> {
        let mut query = doc! { "_id.shard_id": shard_id };
        if !domain_id.is_empty() {
            query.insert("_id.domain_id", domain_id);
            if !scope.is_empty() && !name.is_empty() {
                query.insert("_id.scope", scope);
                query.insert("_id.name", name);
            }
        }
        let rows = self.acks.clone();
        blocking(
            move || {
                rows.find(query)
                    .sort(doc! { "_id": 1 })
                    .run()
                    .map_err(history_driver_error)?
                    .map(|row| {
                        let row = row.map_err(history_driver_error)?;
                        let text = |field| {
                            row.partition
                                .get_str(field)
                                .map(str::to_owned)
                                .map_err(internal)
                        };
                        Ok(DlqAck {
                            domain_id: text("domain_id")?,
                            scope: text("scope")?,
                            name: text("name")?,
                            category: row.partition.get_i32("category").map_err(internal)?,
                            key: decode_key(&row.key)?,
                        })
                    })
                    .collect()
            },
            internal,
        )
        .await
    }

    pub async fn write_ack(
        &self,
        partition: DlqPartition<'_>,
        key: DlqKey,
        if_not_exists: bool,
    ) -> Result<(), E> {
        let filter = doc! { "_id": partition_key(partition) };
        let values = doc! { "key": encode_key(key), "last_updated_at": DateTime::now() };
        let operator = if if_not_exists {
            "$setOnInsert"
        } else {
            "$set"
        };
        let mut update = Document::new();
        update.insert(operator, values);
        let rows = self.acks.clone();
        blocking(
            move || match rows.update_one(filter, update).upsert(true).run() {
                Ok(_) => Ok(()),
                Err(error) if if_not_exists && is_duplicate_key(&error) => Ok(()),
                Err(error) => Err(history_driver_error(error)),
            },
            internal,
        )
        .await
    }
}

fn partition_key(partition: DlqPartition<'_>) -> Document {
    doc! {
        "shard_id": partition.shard_id,
        "domain_id": partition.domain_id,
        "scope": partition.scope,
        "name": partition.name,
        "category": partition.category,
    }
}

fn encode_key(key: DlqKey) -> Document {
    doc! {
        "scheduled": key.scheduled_nanos.is_some(),
        "nanos": key.scheduled_nanos.unwrap_or_default(),
        "task_id": key.task_id,
    }
}

fn decode_key(key: &Document) -> Result<DlqKey, E> {
    let scheduled = key.get_bool("scheduled").map_err(internal)?;
    let nanos = key.get_i64("nanos").map_err(internal)?;
    Ok(DlqKey {
        scheduled_nanos: scheduled.then_some(nanos),
        task_id: key.get_i64("task_id").map_err(internal)?,
    })
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
