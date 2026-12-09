//! Domain replication queues and consumer acknowledgements.

use std::collections::HashMap;

use mongodb::{
    bson::{doc, Binary, Bson, Document},
    error::Error as DriverError,
    options::ReturnDocument,
    sync::{Client, ClientSession, Collection},
};
use serde::{Deserialize, Serialize};

use super::{binary, history_driver_error, is_duplicate_key, transaction, unique_index, MongoDb};
use crate::{history_contract::PersistenceError as E, matching_postgres::outside_runtime};

pub(super) const MAIN: i32 = 1;
pub(super) const DLQ: i32 = -MAIN;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Message {
    queue_type: i32,
    pub(super) id: i64,
    pub(super) payload: Binary,
}

#[derive(Clone, Deserialize)]
struct Metadata {
    ack_levels: HashMap<String, i64>,
}

#[derive(Clone)]
pub(super) struct MongoDomainQueue {
    client: Client,
    messages: Collection<Message>,
    metadata: Collection<Metadata>,
}

impl MongoDomainQueue {
    pub(super) fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            messages: db.database.collection("domain_queue_messages"),
            metadata: db.database.collection("domain_queue_metadata"),
        };
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            store
                .messages
                .create_index(unique_index(
                    "domain_queue_message",
                    doc! { "queue_type": 1, "id": 1 },
                ))
                .run()?;
            for queue_type in [MAIN, DLQ] {
                match store
                    .metadata
                    .update_one(
                        doc! { "_id": queue_type },
                        doc! { "$setOnInsert": { "ack_levels": {}, "revision": 0_i64 } },
                    )
                    .upsert(true)
                    .run()
                {
                    Ok(_) => (),
                    Err(error) if is_duplicate_key(&error) => (),
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(())
        })?;
        Ok(store)
    }

    pub(super) fn enqueue(&self, queue_type: i32, payload: Vec<u8>) -> Result<i64, E> {
        let payload = binary(payload);
        outside_runtime(|| {
            transaction(&self.client, |session| {
                let metadata = self.lock(queue_type, session)?;
                let tail = self
                    .messages
                    .find_one(doc! { "queue_type": queue_type })
                    .sort(doc! { "id": -1 })
                    .session(&mut *session)
                    .run()?
                    .map_or(-1, |row| row.id);
                let high_watermark = if queue_type == MAIN {
                    metadata.ack_levels.values().copied().fold(tail, i64::max)
                } else {
                    tail
                };
                let id = high_watermark.checked_add(1).ok_or_else(|| {
                    DriverError::custom(E::InternalDataInconsistency(
                        "domain queue message ID overflow".into(),
                    ))
                })?;
                self.messages
                    .insert_one(Message {
                        queue_type,
                        id,
                        payload: payload.clone(),
                    })
                    .session(session)
                    .run()?;
                Ok(id)
            })
            .map_err(history_driver_error)
        })
    }

    pub(super) fn read(
        &self,
        queue_type: i32,
        exclusive_begin: i64,
        inclusive_end: i64,
        limit: usize,
    ) -> Result<Vec<Message>, E> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let limit = i64::try_from(limit).map_err(|error| E::InvalidArgument(error.to_string()))?;
        let filter = doc! {
            "queue_type": queue_type,
            "id": { "$gt": exclusive_begin, "$lte": inclusive_end },
        };
        outside_runtime(|| {
            self.messages
                .find(filter)
                .sort(doc! { "id": 1 })
                .limit(limit)
                .run()
                .map_err(history_driver_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(history_driver_error)
        })
    }

    pub(super) fn delete(&self, queue_type: i32, ids: Document) -> Result<(), E> {
        outside_runtime(|| {
            transaction(&self.client, |session| {
                self.lock(queue_type, session)?;
                self.messages
                    .delete_many(doc! { "queue_type": queue_type, "id": &ids })
                    .session(session)
                    .run()?;
                Ok(())
            })
            .map_err(history_driver_error)
        })
    }

    pub(super) fn count(&self, queue_type: i32) -> Result<i64, E> {
        outside_runtime(|| {
            let count = self
                .messages
                .count_documents(doc! { "queue_type": queue_type })
                .run()
                .map_err(history_driver_error)?;
            i64::try_from(count).map_err(|error| E::Internal(error.to_string()))
        })
    }

    pub(super) fn ack_levels(&self, queue_type: i32) -> Result<HashMap<String, i64>, E> {
        outside_runtime(|| {
            self.metadata
                .find_one(doc! { "_id": queue_type })
                .run()
                .map(|row| row.map_or_else(HashMap::new, |metadata| metadata.ack_levels))
                .map_err(history_driver_error)
        })
    }

    pub(super) fn update_ack(&self, queue_type: i32, cluster: &str, id: i64) -> Result<(), E> {
        outside_runtime(|| {
            transaction(&self.client, |session| {
                let mut metadata = self.lock(queue_type, session)?;
                let level = metadata
                    .ack_levels
                    .entry(cluster.to_owned())
                    .or_insert(i64::MIN);
                if *level > id {
                    return Ok(());
                }
                *level = id;
                let levels: Document = metadata
                    .ack_levels
                    .into_iter()
                    .map(|(cluster, level)| (cluster, Bson::Int64(level)))
                    .collect();
                self.metadata
                    .update_one(
                        doc! { "_id": queue_type },
                        doc! { "$set": { "ack_levels": levels } },
                    )
                    .session(session)
                    .run()?;
                Ok(())
            })
            .map_err(history_driver_error)
        })
    }

    fn lock(
        &self,
        queue_type: i32,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<Metadata> {
        self.metadata
            .find_one_and_update(
                doc! { "_id": queue_type },
                doc! { "$inc": { "revision": 1_i64 } },
            )
            .return_document(ReturnDocument::After)
            .session(session)
            .run()?
            .ok_or_else(|| {
                DriverError::custom(E::InternalDataInconsistency(
                    "domain queue metadata is missing".into(),
                ))
            })
    }
}
