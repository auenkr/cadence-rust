//! Bucket leases fence atomic waiter batches. Neighboring task IDs share a
//! small item so a Go writer's 100-task batch fits under DynamoDB's action limit.
use std::collections::BTreeMap;

use async_trait::async_trait;
use aws_sdk_dynamodb::types::{ConditionCheck, Delete, Put, ReturnValue, TransactWriteItem};
use cadence_common::go_string::GoString;
use uuid::Uuid;

use crate::semaphore_tasks::{
    plan_claim, BucketState, ClaimPlan, SemaphoreTask, SemaphoreTaskBucket,
    SemaphoreTaskError as E, SemaphoreTaskStore, INITIAL_ACK_LEVEL, INITIAL_RANGE_ID,
};

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, sdk_error, string, take_bytes, DynamoError,
    DynamoTable, Item, ABSENT,
};

const CONTROL: &str = "control";
const GROUP_SIZE: i64 = 16;
const BODY: &str = "body";
const MAX_GROUPS_PER_WRITE: usize = 99;
type Result<T> = std::result::Result<T, E>;

#[derive(Debug)]
pub struct DynamoSemaphoreTaskStore {
    table: DynamoTable,
}

impl DynamoSemaphoreTaskStore {
    pub fn new(table: DynamoTable) -> Self {
        Self { table }
    }

    async fn state(&self, partition: &str) -> Result<Option<BucketState>> {
        self.table
            .get(partition, CONTROL)
            .await
            .map_err(internal)?
            .as_ref()
            .map(decode_control)
            .transpose()
    }

    async fn update_control(
        &self,
        partition: &str,
        expected: i64,
        field: &str,
        value: i64,
    ) -> Result<BucketState> {
        match self
            .table
            .client
            .update_item()
            .table_name(&self.table.name)
            .set_key(Some(key(partition, CONTROL)))
            .condition_expression("range_id = :expected")
            .expression_attribute_values(":expected", number(expected))
            .update_expression("SET #field = :value")
            .expression_attribute_names("#field", field)
            .expression_attribute_values(":value", number(value))
            .return_values(ReturnValue::AllNew)
            .send()
            .await
        {
            Ok(result) => result
                .attributes
                .as_ref()
                .map(decode_control)
                .transpose()?
                .ok_or_else(fence),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_conditional_check_failed_exception()) =>
            {
                Err(fence())
            }
            Err(error) => Err(internal(sdk_error(error))),
        }
    }

    fn put_group(
        &self,
        partition: &str,
        sort: &str,
        previous: Option<&str>,
        tasks: &BTreeMap<i64, SemaphoreTask>,
    ) -> Result<TransactWriteItem> {
        let mut row = key(partition, sort);
        row.insert(
            BODY.into(),
            binary(serde_json::to_vec(tasks).map_err(internal)?),
        );
        row.insert("revision".into(), string(Uuid::new_v4().to_string()));
        let mut put = Put::builder()
            .table_name(&self.table.name)
            .set_item(Some(row));
        put = match previous {
            Some(previous) => put
                .condition_expression("revision = :previous")
                .expression_attribute_values(":previous", string(previous)),
            None => put.condition_expression(ABSENT),
        };
        Ok(TransactWriteItem::builder()
            .put(put.build().map_err(internal)?)
            .build())
    }

    fn group_query(
        &self,
        partition: &str,
        read_level: i64,
        max_level: i64,
    ) -> aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder {
        self.table
            .query(partition)
            .key_condition_expression("pk = :pk AND sk BETWEEN :begin AND :end")
            .expression_attribute_values(":begin", string(group_sort(read_level + 1)))
            .expression_attribute_values(":end", string(group_sort(max_level)))
    }

    async fn read_groups(
        &self,
        partition: &str,
        read_level: i64,
        max_level: i64,
        limit: usize,
    ) -> Result<Vec<SemaphoreTask>> {
        let mut cursor = None;
        let mut tasks = Vec::new();
        while read_level < max_level && tasks.len() < limit {
            let output = self
                .group_query(partition, read_level, max_level)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(internal)?;
            for row in output.items.unwrap_or_default() {
                let (_, group) = decode_group(Some(row))?;
                let wanted = group
                    .into_values()
                    .filter(|task| task.task_id > read_level && task.task_id <= max_level);
                tasks.extend(wanted.take(limit - tasks.len()));
                if tasks.len() == limit {
                    return Ok(tasks);
                }
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        Ok(tasks)
    }

    async fn complete_group(
        &self,
        partition: &str,
        sort: &str,
        read_level: i64,
        ack: i64,
    ) -> Result<()> {
        for _ in 0..8 {
            let (revision, mut tasks) =
                decode_group(self.table.get(partition, sort).await.map_err(internal)?)?;
            let Some(revision) = revision else {
                return Ok(());
            };
            let len = tasks.len();
            tasks.retain(|id, _| *id <= read_level || *id > ack);
            if tasks.len() == len {
                return Ok(());
            }
            let write = if tasks.is_empty() {
                let delete = Delete::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(partition, sort)))
                    .condition_expression("revision = :revision")
                    .expression_attribute_values(":revision", string(&revision))
                    .build()
                    .map_err(internal)?;
                TransactWriteItem::builder().delete(delete).build()
            } else {
                self.put_group(partition, sort, Some(&revision), &tasks)?
            };
            match self.table.transact(vec![write]).await {
                Ok(()) => return Ok(()),
                Err(error) if error.canceled_at(0) => continue,
                Err(error) => return Err(internal(error)),
            }
        }
        Err(contention())
    }
}

#[async_trait]
impl SemaphoreTaskStore for DynamoSemaphoreTaskStore {
    async fn claim_bucket(
        &self,
        bucket: &SemaphoreTaskBucket,
        requested: i64,
    ) -> Result<BucketState> {
        let partition = partition(bucket)?;
        match plan_claim(bucket, requested, self.state(&partition).await?)? {
            ClaimPlan::Create => {
                let mut row = key(&partition, CONTROL);
                row.insert("range_id".into(), number(INITIAL_RANGE_ID));
                row.insert("ack_level".into(), number(INITIAL_ACK_LEVEL));
                let state = decode_control(&row)?;
                let put = self.table.insert(row).map_err(internal)?;
                self.table.transact(vec![put]).await.map_err(|error| {
                    if error.canceled_at(0) {
                        fence()
                    } else {
                        internal(error)
                    }
                })?;
                Ok(state)
            }
            ClaimPlan::Bump {
                previous_range_id,
                new_range_id,
                ..
            } => {
                self.update_control(&partition, previous_range_id, "range_id", new_range_id)
                    .await
            }
        }
    }

    async fn get_bucket_state(&self, bucket: &SemaphoreTaskBucket) -> Result<BucketState> {
        self.state(&partition(bucket)?)
            .await?
            .ok_or_else(|| E::NotFound("semaphore bucket not found".into()))
    }

    async fn update_bucket_state(
        &self,
        bucket: &SemaphoreTaskBucket,
        range: i64,
        ack: i64,
    ) -> Result<()> {
        self.update_control(&partition(bucket)?, range, "ack_level", ack)
            .await
            .map(|_| ())
    }

    async fn create_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        range: i64,
        tasks: &[SemaphoreTask],
    ) -> Result<()> {
        let partition = partition(bucket)?;
        let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for task in tasks {
            let mut task = task.clone();
            task.run_id = uuid(&task.run_id)?.to_string();
            groups
                .entry(group_sort(task.task_id))
                .or_default()
                .push(task);
        }
        if groups.len() > MAX_GROUPS_PER_WRITE {
            return Err(E::Invalid(
                "semaphore task batch exceeds DynamoDB's atomic group limit".into(),
            ));
        }
        let fence_check = ConditionCheck::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(&partition, CONTROL)))
            .condition_expression("range_id = :range")
            .expression_attribute_values(":range", number(range))
            .build()
            .map_err(internal)?;
        for _ in 0..8 {
            let mut writes = vec![TransactWriteItem::builder()
                .condition_check(fence_check.clone())
                .build()];
            for (sort, incoming) in &groups {
                let (revision, mut group) =
                    decode_group(self.table.get(&partition, sort).await.map_err(internal)?)?;
                group.extend(incoming.iter().cloned().map(|task| (task.task_id, task)));
                writes.push(self.put_group(&partition, sort, revision.as_deref(), &group)?);
            }
            match self.table.transact(writes).await {
                Ok(()) => return Ok(()),
                Err(error) if error.canceled_at(0) => return Err(fence()),
                Err(DynamoError::Canceled(_)) => continue,
                Err(error) => return Err(internal(error)),
            }
        }
        Err(contention())
    }

    async fn get_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<SemaphoreTask>> {
        if size <= 0 {
            return Err(E::Invalid(format!(
                "BatchSize must be positive, got {size}"
            )));
        }
        self.read_groups(&partition(bucket)?, read_level, max, size as usize)
            .await
    }

    async fn range_complete_tasks(
        &self,
        bucket: &SemaphoreTaskBucket,
        read_level: i64,
        ack: i64,
    ) -> Result<()> {
        if read_level >= ack {
            return Ok(());
        }
        let partition = partition(bucket)?;
        let mut cursor = None;
        loop {
            let output = self
                .group_query(&partition, read_level, ack)
                .projection_expression("sk")
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(internal)?;
            for row in output.items.unwrap_or_default() {
                self.complete_group(
                    &partition,
                    get_str(&row, "sk").map_err(internal)?,
                    read_level,
                    ack,
                )
                .await?;
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        Ok(())
    }

    async fn get_tasks_count(&self, bucket: &SemaphoreTaskBucket, read_level: i64) -> Result<i64> {
        if read_level == i64::MAX {
            return Ok(0);
        }
        let partition = partition(bucket)?;
        let mut cursor = None;
        let mut count = 0_i64;
        loop {
            let output = self
                .group_query(&partition, read_level, i64::MAX)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(internal)?;
            for row in output.items.unwrap_or_default() {
                let (_, group) = decode_group(Some(row))?;
                count = count
                    .checked_add(group.keys().filter(|id| **id > read_level).count() as i64)
                    .ok_or_else(|| internal("semaphore task count overflow"))?;
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        Ok(count)
    }
}

fn decode_control(row: &Item) -> Result<BucketState> {
    Ok(BucketState {
        range_id: get_i64(row, "range_id").map_err(internal)?,
        ack_level: get_i64(row, "ack_level").map_err(internal)?,
    })
}

fn decode_group(row: Option<Item>) -> Result<(Option<String>, BTreeMap<i64, SemaphoreTask>)> {
    let Some(mut row) = row else {
        return Ok((None, BTreeMap::new()));
    };
    let revision = get_str(&row, "revision").map_err(internal)?.to_owned();
    let data = take_bytes(&mut row, BODY).map_err(internal)?;
    Ok((
        Some(revision),
        serde_json::from_slice(&data).map_err(internal)?,
    ))
}

fn partition(bucket: &SemaphoreTaskBucket) -> Result<String> {
    let name = super::semaphore::semaphore_partition(
        &GoString::from(bucket.domain_id.as_str()),
        &GoString::from(bucket.semaphore_name.as_str()),
    )
    .map_err(|error| E::Invalid(error.to_string()))?;
    Ok(format!("waiters#{name}#{}", bucket.bucket))
}

fn uuid(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).map_err(|error| E::Invalid(error.to_string()))
}

fn group_sort(id: i64) -> String {
    format!("group#{:016x}", ordered_i64(id.div_euclid(GROUP_SIZE)))
}

fn fence() -> E {
    E::ConditionFailed("semaphore bucket range changed".into())
}

fn contention() -> E {
    E::Internal("concurrent semaphore task changes".into())
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}
