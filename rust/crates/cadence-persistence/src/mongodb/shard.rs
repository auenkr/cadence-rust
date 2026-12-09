use async_trait::async_trait;
use mongodb::{
    bson::doc,
    error::Error as DriverError,
    sync::{ClientSession, Collection},
};
use serde::{Deserialize, Serialize};

use super::{binary, blocking, is_duplicate_key, MongoDb};
use crate::{
    history_contract::PersistenceError,
    history_sql::{HistoryPersistenceError as E, ShardRow, ShardStore},
};

const SHARDS: &str = "shards";

#[derive(Clone, Serialize, Deserialize)]
struct ShardDocument {
    #[serde(rename = "_id")]
    shard_id: i32,
    range_id: i64,
    data: mongodb::bson::Binary,
    data_encoding: String,
}

#[derive(Clone)]
pub struct MongoShardStore {
    shards: Collection<ShardDocument>,
}

impl MongoShardStore {
    pub fn new(db: &MongoDb) -> Self {
        Self {
            shards: db.database.collection(SHARDS),
        }
    }

    /// Acquire a real document write lock in a workflow transaction. A
    /// snapshot read alone would allow a stale writer to commit on a new range.
    pub(super) fn lock_range(
        &self,
        shard_id: i32,
        expected_range_id: i64,
        session: &mut ClientSession,
    ) -> Result<(), DriverError> {
        let result = self
            .shards
            .update_one(
                doc! { "_id": shard_id, "range_id": expected_range_id },
                doc! { "$inc": { "write_version": 1_i64 } },
            )
            .session(&mut *session)
            .run()?;
        if result.matched_count == 1 {
            return Ok(());
        }
        let actual = self
            .shards
            .find_one(doc! { "_id": shard_id })
            .session(session)
            .run()?;
        let Some(actual) = actual else {
            return Err(DriverError::custom(PersistenceError::Internal(format!(
                "shard {shard_id} does not exist"
            ))));
        };
        Err(DriverError::custom(PersistenceError::ShardOwnershipLost {
            shard_id,
            expected_range_id,
            actual_range_id: actual.range_id,
        }))
    }

    fn read(shards: &Collection<ShardDocument>, shard_id: i32) -> Result<Option<ShardDocument>, E> {
        shards
            .find_one(doc! { "_id": shard_id })
            .run()
            .map_err(internal)
    }
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}

#[async_trait]
impl ShardStore for MongoShardStore {
    async fn create_shard(&self, row: ShardRow) -> Result<(), E> {
        let shards = self.shards.clone();
        blocking(
            move || {
                let shard = ShardDocument {
                    shard_id: row.shard_id,
                    range_id: row.range_id,
                    data: binary(row.data),
                    data_encoding: row.data_encoding,
                };
                match shards.insert_one(&shard).run() {
                    Ok(_) => Ok(()),
                    Err(error) if is_duplicate_key(&error) => Err(E::AlreadyExists(format!(
                        "Shard already exists. ShardId: {}",
                        row.shard_id
                    ))),
                    Err(error) => Err(internal(error)),
                }
            },
            internal,
        )
        .await
    }

    async fn get_shard(&self, shard_id: i32) -> Result<ShardRow, E> {
        let shards = self.shards.clone();
        blocking(
            move || {
                let shard = Self::read(&shards, shard_id)?.ok_or_else(|| {
                    E::EntityNotExists(format!("shard {shard_id} does not exist"))
                })?;
                Ok(ShardRow {
                    shard_id: shard.shard_id,
                    range_id: shard.range_id,
                    data: shard.data.bytes,
                    data_encoding: shard.data_encoding,
                })
            },
            internal,
        )
        .await
    }

    async fn update_shard(&self, row: ShardRow, previous_range_id: i64) -> Result<(), E> {
        let shards = self.shards.clone();
        blocking(
            move || {
                let result = shards
                    .update_one(
                        doc! { "_id": row.shard_id, "range_id": previous_range_id },
                        doc! { "$set": {
                            "range_id": row.range_id,
                            "data": binary(row.data),
                            "data_encoding": row.data_encoding,
                        } },
                    )
                    .run()
                    .map_err(internal)?;
                if result.matched_count == 1 {
                    return Ok(());
                }
                let current = Self::read(&shards, row.shard_id)?
                    .ok_or_else(|| E::Internal(format!("shard {} does not exist", row.shard_id)))?;
                Err(E::ShardOwnershipLost {
                    shard_id: row.shard_id,
                    previous_range_id,
                    current_range_id: current.range_id,
                })
            },
            internal,
        )
        .await
    }
}
