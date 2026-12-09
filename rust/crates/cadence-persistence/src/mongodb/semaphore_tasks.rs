//! MongoDB semaphore waiter queues fenced by the bucket's control document.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use mongodb::{
    bson::{doc, Document},
    error::Error as DriverError,
    options::ReturnDocument,
    sync::{Client, Collection},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{binary, blocking, is_duplicate_key, transaction, unique_index, MongoDb};
use crate::{
    matching_postgres::outside_runtime,
    semaphore_tasks::{
        plan_claim, BucketState, ClaimPlan, SemaphoreTask, SemaphoreTaskBucket,
        SemaphoreTaskError as E, SemaphoreTaskStore, INITIAL_ACK_LEVEL, INITIAL_RANGE_ID,
    },
};

#[derive(Clone, Deserialize)]
struct Control {
    range_id: i64,
    ack_level: i64,
}

impl From<Control> for BucketState {
    fn from(row: Control) -> Self {
        Self {
            range_id: row.range_id,
            ack_level: row.ack_level,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Waiter {
    bucket: Document,
    task_id: i64,
    workflow_id: String,
    run_id: String,
    hold_id: i64,
    acquire_deadline: Option<DateTime<Utc>>,
    created_time: Option<DateTime<Utc>>,
}

impl Waiter {
    fn new(bucket: Document, task: &SemaphoreTask) -> Result<Self, E> {
        let run_id = uuid(&task.run_id)?.to_string();
        Ok(Self {
            bucket,
            task_id: task.task_id,
            workflow_id: task.workflow_id.clone(),
            run_id,
            hold_id: task.hold_id,
            acquire_deadline: task.acquire_deadline,
            created_time: task.created_time,
        })
    }

    fn into_task(self) -> SemaphoreTask {
        SemaphoreTask {
            task_id: self.task_id,
            workflow_id: self.workflow_id,
            run_id: self.run_id,
            hold_id: self.hold_id,
            acquire_deadline: self.acquire_deadline,
            created_time: self.created_time,
        }
    }
}

#[derive(Clone)]
pub struct MongoSemaphoreTaskStore {
    client: Client,
    control: Collection<Control>,
    waiters: Collection<Waiter>,
}

impl std::fmt::Debug for MongoSemaphoreTaskStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoSemaphoreTaskStore")
            .finish_non_exhaustive()
    }
}

impl MongoSemaphoreTaskStore {
    pub fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let control = db.database.collection("semaphore_task_control");
        let waiters = db.database.collection("semaphore_tasks");
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            waiters
                .create_index(unique_index(
                    "semaphore_task_key",
                    doc! { "bucket": 1, "task_id": 1 },
                ))
                .run()?;
            Ok(())
        })?;
        Ok(Self {
            client: db.client.clone(),
            control,
            waiters,
        })
    }
}

#[async_trait]
impl SemaphoreTaskStore for MongoSemaphoreTaskStore {
    async fn claim_bucket(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
    ) -> Result<BucketState, E> {
        let key = bucket_key(bucket)?;
        let bucket = bucket.clone();
        let control = self.control.clone();
        blocking(move || {
            let state = control.find_one(doc! { "_id": &key }).run().map_err(internal)?.map(BucketState::from);
            match plan_claim(&bucket, range_id, state)? {
                ClaimPlan::Create => {
                    match control.clone_with_type::<Document>().insert_one(doc! {
                        "_id": key, "range_id": INITIAL_RANGE_ID, "ack_level": INITIAL_ACK_LEVEL,
                    }).run() {
                        Ok(_) => Ok(BucketState { range_id: INITIAL_RANGE_ID, ack_level: INITIAL_ACK_LEVEL }),
                        Err(error) if is_duplicate_key(&error) => Err(fence()),
                        Err(error) => Err(internal(error)),
                    }
                }
                ClaimPlan::Bump { previous_range_id, new_range_id, .. } => {
                    let updated = control.find_one_and_update(
                        doc! { "_id": key, "range_id": previous_range_id },
                        doc! { "$set": { "range_id": new_range_id } },
                    ).return_document(ReturnDocument::After).run().map_err(internal)?;
                    updated.map(BucketState::from).ok_or_else(fence)
                }
            }
        }, internal).await
    }

    async fn get_bucket_state(&self, bucket: &SemaphoreTaskBucket) -> Result<BucketState, E> {
        let key = bucket_key(bucket)?;
        let control = self.control.clone();
        blocking(
            move || {
                control
                    .find_one(doc! { "_id": key })
                    .run()
                    .map_err(internal)?
                    .map(BucketState::from)
                    .ok_or_else(|| E::NotFound("semaphore bucket not found".into()))
            },
            internal,
        )
        .await
    }

    async fn update_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        ack_level: i64,
    ) -> Result<(), E> {
        let filter = doc! { "_id": bucket_key(bucket)?, "range_id": range_id };
        let control = self.control.clone();
        blocking(
            move || {
                let updated = control
                    .update_one(filter, doc! { "$set": { "ack_level": ack_level } })
                    .run()
                    .map_err(internal)?;
                if updated.matched_count == 1 {
                    Ok(())
                } else {
                    Err(fence())
                }
            },
            internal,
        )
        .await
    }

    async fn create_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        range_id: i64,
        tasks: &[SemaphoreTask],
    ) -> Result<(), E> {
        let key = bucket_key(bucket)?;
        let tasks = tasks
            .iter()
            .map(|task| Waiter::new(key.clone(), task))
            .collect::<Result<Vec<_>, _>>()?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    let result = store
                        .control
                        .update_one(
                            doc! { "_id": &key, "range_id": range_id },
                            doc! { "$inc": { "revision": 1_i64 } },
                        )
                        .session(&mut *session)
                        .run()?;
                    if result.matched_count == 0 {
                        return Err(DriverError::custom(fence()));
                    }
                    for task in &tasks {
                        store
                            .waiters
                            .replace_one(doc! { "bucket": &key, "task_id": task.task_id }, task)
                            .upsert(true)
                            .session(&mut *session)
                            .run()?;
                    }
                    Ok(())
                })
                .map_err(|error| {
                    if error.get_custom::<E>().is_some() {
                        fence()
                    } else {
                        internal(error)
                    }
                })
            },
            internal,
        )
        .await
    }

    async fn get_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        max_read_level: i64,
        batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, E> {
        if batch_size <= 0 {
            return Err(E::Invalid(format!(
                "BatchSize must be positive, got {batch_size}"
            )));
        }
        let key = doc! { "bucket": bucket_key(bucket)?, "task_id": { "$gt": read_level, "$lte": max_read_level } };
        let waiters = self.waiters.clone();
        blocking(
            move || {
                waiters
                    .find(key)
                    .sort(doc! { "task_id": 1 })
                    .limit(i64::from(batch_size))
                    .run()
                    .map_err(internal)?
                    .map(|row| row.map(Waiter::into_task).map_err(internal))
                    .collect()
            },
            internal,
        )
        .await
    }

    async fn range_complete_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        ack_level: i64,
    ) -> Result<(), E> {
        let filter = doc! { "bucket": bucket_key(bucket)?, "task_id": { "$gt": read_level, "$lte": ack_level } };
        let waiters = self.waiters.clone();
        blocking(
            move || {
                waiters
                    .delete_many(filter)
                    .run()
                    .map(|_| ())
                    .map_err(internal)
            },
            internal,
        )
        .await
    }

    async fn get_tasks_count(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
    ) -> Result<i64, E> {
        let filter = doc! { "bucket": bucket_key(bucket)?, "task_id": { "$gt": read_level } };
        let waiters = self.waiters.clone();
        blocking(
            move || {
                let count = waiters.count_documents(filter).run().map_err(internal)?;
                i64::try_from(count).map_err(internal)
            },
            internal,
        )
        .await
    }
}

fn bucket_key(bucket: &SemaphoreTaskBucket) -> Result<Document, E> {
    let domain_id = uuid(&bucket.domain_id)?;
    Ok(doc! { "domain_id": binary(domain_id.as_bytes().to_vec()),
    "semaphore_name": &bucket.semaphore_name, "bucket": bucket.bucket })
}

fn uuid(value: &str) -> Result<Uuid, E> {
    Uuid::parse_str(value).map_err(|error| E::Invalid(error.to_string()))
}

fn fence() -> E {
    E::ConditionFailed("semaphore bucket range ID changed or bucket does not exist".into())
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
