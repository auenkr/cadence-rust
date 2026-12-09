//! History cross-cluster transfers partitioned by shard and destination.

use mongodb::{
    bson::{doc, Binary, Document},
    sync::{Client, Collection},
};
use serde::{Deserialize, Serialize};

use super::{binary, blocking, history_driver_error, transaction, unique_index, MongoDb};
use crate::{
    history_contract::{CrossClusterTask, PersistenceError as E},
    matching_postgres::outside_runtime,
    sqlblobs::{cross_cluster_task_from_struct, cross_cluster_task_to_struct, Encoding},
};

#[derive(Clone, Serialize, Deserialize)]
struct CrossClusterRow {
    shard_id: i32,
    target_cluster: String,
    task_id: i64,
    data: Binary,
    encoding: String,
}

impl CrossClusterRow {
    fn encode(shard_id: i32, task: CrossClusterTask, encoding: Encoding) -> Result<Self, E> {
        let payload = cross_cluster_task_to_struct(&task).map_err(internal)?;
        Ok(Self {
            shard_id,
            target_cluster: task.target_cluster,
            task_id: task.transfer_task.task_id,
            data: binary(encoding.encode(&payload).map_err(internal)?),
            encoding: encoding.as_str().to_owned(),
        })
    }

    fn decode(self) -> Result<CrossClusterTask, E> {
        let payload = Encoding::parse(&self.encoding)
            .and_then(|encoding| encoding.decode(&self.data.bytes))
            .map_err(internal)?;
        let mut task = cross_cluster_task_from_struct(&payload).map_err(internal)?;
        task.transfer_task.task_id = self.task_id;
        task.target_cluster = self.target_cluster;
        Ok(task)
    }
}

#[derive(Clone)]
pub struct MongoCrossClusterTaskStore {
    client: Client,
    rows: Collection<CrossClusterRow>,
    encoding: Encoding,
}

impl MongoCrossClusterTaskStore {
    pub fn open(db: &MongoDb, encoding: Encoding) -> anyhow::Result<Self> {
        let rows = db.database.collection("cross_cluster_tasks");
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            rows.create_index(unique_index(
                "cross_cluster_task_key",
                doc! { "shard_id": 1, "target_cluster": 1, "task_id": 1 },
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

    pub async fn create(&self, shard_id: i32, tasks: Vec<CrossClusterTask>) -> Result<(), E> {
        if tasks.is_empty() {
            return Ok(());
        }
        let tasks = tasks
            .into_iter()
            .map(|task| CrossClusterRow::encode(shard_id, task, self.encoding))
            .collect::<Result<Vec<_>, _>>()?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    for row in &tasks {
                        let mut key = partition(shard_id, &row.target_cluster);
                        key.insert("task_id", row.task_id);
                        store
                            .rows
                            .replace_one(key, row)
                            .upsert(true)
                            .session(&mut *session)
                            .run()?;
                    }
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn get(
        &self,
        shard_id: i32,
        target_cluster: &str,
        inclusive_min: i64,
        exclusive_max: i64,
        page_size: i32,
    ) -> Result<Vec<CrossClusterTask>, E> {
        if page_size <= 0 {
            return Ok(Vec::new());
        }
        let mut filter = partition(shard_id, target_cluster);
        filter.insert(
            "task_id",
            doc! { "$gte": inclusive_min, "$lt": exclusive_max },
        );
        let rows = self.rows.clone();
        blocking(
            move || {
                rows.find(filter)
                    .sort(doc! { "task_id": 1 })
                    .limit(i64::from(page_size))
                    .run()
                    .map_err(history_driver_error)?
                    .map(|row| {
                        row.map_err(history_driver_error)
                            .and_then(CrossClusterRow::decode)
                    })
                    .collect()
            },
            internal,
        )
        .await
    }

    pub async fn complete(
        &self,
        shard_id: i32,
        target_cluster: &str,
        task_id: i64,
    ) -> Result<(), E> {
        let mut filter = partition(shard_id, target_cluster);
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
}

fn partition(shard_id: i32, target_cluster: &str) -> Document {
    doc! { "shard_id": shard_id, "target_cluster": target_cluster }
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
