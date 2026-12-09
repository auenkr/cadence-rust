//! Durable Matching queues over a dedicated DynamoDB table.

mod batches;
mod catalog;
mod contracts;

pub(super) use batches::reap_page;

use std::collections::HashMap;
use std::sync::Arc;

use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Delete, Put, TransactWriteItem};
use cadence_common::go_string::GoString;
use uuid::Uuid;

use crate::matching_blob::{
    decode_task_bytes, decode_task_list_bytes, encode_task_list_bytes, TaskListDataBytes,
};
use crate::matching_native_task_store::{
    AllocatedTaskBytes, MatchingTaskStoreBytesError as BytesError, Result, TaskListKeyBytes,
    TaskListRecordBytes,
};
use crate::matching_task_store::{BackendErrorKind, MatchingTaskStoreError};

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, sdk_error, string, take_bytes,
    BlockingDriver, DynamoError, DynamoTable, Item,
};

const LIST: &str = "list";
const TASK_PREFIX: &str = "task#";
const FIRST_TASK: &str = "task#0000000000000000";
const LAST_TASK: &str = "task#ffffffffffffffff";
const RANGE: &str = "range_id";
const REVISION: &str = "revision";
const DATA: &str = "data";
const ROW_KIND: &str = "matching_kind";
// Leaves space for key and metadata attributes under the 400 KiB item limit.
const MAX_BLOB: usize = 380 * 1024;
const STICKY_LIFETIME_NANOS: i64 = 86_400_000_000_000;

#[derive(Clone, Debug)]
pub struct DynamoMatchingTaskStore {
    table: DynamoTable,
    driver: Arc<BlockingDriver>,
}

impl DynamoMatchingTaskStore {
    /// Open an existing, bootstrapped table using AWS SDK credential and region providers.
    pub fn connect(table_name: &str, bootstrap: bool) -> anyhow::Result<Self> {
        let driver = Arc::new(BlockingDriver::new()?);
        let mut table = driver.run(DynamoTable::from_aws_environment(table_name));
        if bootstrap {
            driver.run(table.bootstrap())?;
        } else {
            driver.run(table.verify())?;
        }
        driver.run(async { table.start_staging_recovery(false, true) });
        Ok(Self { table, driver })
    }

    pub fn new(table: DynamoTable) -> std::io::Result<Self> {
        Ok(Self {
            table,
            driver: Arc::new(BlockingDriver::new()?),
        })
    }

    fn row(&self, pk: &str, sk: &str, queue: &TaskListKeyBytes, kind: &str) -> Item {
        let mut item = key(pk, sk);
        item.insert(ROW_KIND.into(), string(kind));
        item.insert(
            "domain_id".into(),
            binary(queue.domain_id.as_bytes().to_vec()),
        );
        item.insert("queue_name".into(), binary(queue.name.as_bytes().to_vec()));
        item.insert("task_type".into(), number(i64::from(queue.task_type)));
        item
    }

    async fn get_list(&self, pk: &str) -> Result<TaskListRecordBytes> {
        let item = self.table.get(pk, LIST).await?;
        let item = item
            .filter(|row| row.contains_key(DATA))
            .ok_or(MatchingTaskStoreError::NotFound)?;
        decode_list(item)
    }

    async fn lease_list(
        &self,
        queue: &TaskListKeyBytes,
        kind: i16,
        previous_range: i64,
        now: i64,
    ) -> Result<TaskListRecordBytes> {
        validate_key(queue)?;
        let pk = queue_pk(queue);
        let previous = self.table.get(&pk, LIST).await?;
        let current = previous
            .as_ref()
            .map(|row| get_i64(row, RANGE))
            .transpose()?
            .unwrap_or(0);
        let active = previous.as_ref().is_some_and(|row| row.contains_key(DATA));
        if previous_range > 0 && (!active || previous_range != current) {
            return Err(fenced(queue, previous_range));
        }
        let range_id = current
            .checked_add(1)
            .ok_or_else(|| bad_input("task list range overflow"))?;
        let mut data = if active {
            decode_list(previous.clone().expect("active task list"))?.data
        } else {
            TaskListDataBytes {
                kind,
                ..Default::default()
            }
        };
        data.last_updated_nanos = now;
        let mut item = self.row(&pk, LIST, queue, LIST);
        item.insert(RANGE.into(), number(range_id));
        item.insert(REVISION.into(), string(Uuid::new_v4().to_string()));
        item.insert(
            DATA.into(),
            binary(checked_blob(encode_task_list_bytes(&data))?),
        );
        self.write_list(queue, previous_range, previous.as_ref(), item)
            .await?;
        data.kind = kind;
        Ok(TaskListRecordBytes { range_id, data })
    }

    async fn change_list(
        &self,
        queue: &TaskListKeyBytes,
        range: i64,
        data: Option<TaskListDataBytes>,
    ) -> Result<()> {
        validate_key(queue)?;
        let pk = queue_pk(queue);
        for _ in 0..4 {
            let previous = self.table.get(&pk, LIST).await?;
            let Some(previous) = previous.filter(|row| row.contains_key(DATA)) else {
                return Err(fenced(queue, range));
            };
            if get_i64(&previous, RANGE)? != range {
                return Err(fenced(queue, range));
            }
            let mut item = self.row(&pk, LIST, queue, LIST);
            item.insert(RANGE.into(), number(range));
            item.insert(REVISION.into(), string(Uuid::new_v4().to_string()));
            if let Some(data) = &data {
                item.insert(
                    DATA.into(),
                    binary(checked_blob(encode_task_list_bytes(data))?),
                );
            }
            match self.write_list(queue, range, Some(&previous), item).await {
                Ok(()) => return Ok(()),
                Err(BytesError::ConditionFailed { .. }) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(DynamoError::Busy("task list changed during update".into()).into())
    }

    async fn write_list(
        &self,
        queue: &TaskListKeyBytes,
        range: i64,
        previous: Option<&Item>,
        item: Item,
    ) -> Result<()> {
        let was_active = previous.is_some_and(|row| row.contains_key(DATA));
        let is_active = item.contains_key(DATA);
        let put = if let Some(previous) = previous {
            TransactWriteItem::builder()
                .put(
                    Put::builder()
                        .table_name(&self.table.name)
                        .set_item(Some(item))
                        .condition_expression("#revision = :old")
                        .expression_attribute_names("#revision", REVISION)
                        .expression_attribute_values(":old", string(get_str(previous, REVISION)?))
                        .build()
                        .map_err(DynamoError::from)?,
                )
                .build()
        } else {
            self.table.insert(item)?
        };
        let mut writes = vec![put];
        if was_active != is_active {
            writes.extend(self.catalog_membership(queue, is_active)?);
        }
        match self.table.transact(writes).await {
            Err(error) if error.canceled_at(0) => Err(fenced(queue, range)),
            result => Ok(result?),
        }
    }

    fn range_fence(&self, pk: &str, range: i64) -> super::Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .condition_check(
                ConditionCheck::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(pk, LIST)))
                    .condition_expression("range_id = :range AND attribute_exists(#data)")
                    .expression_attribute_values(":range", number(range))
                    .expression_attribute_names("#data", DATA)
                    .build()?,
            )
            .build())
    }

    async fn scan_tasks(
        &self,
        pk: &str,
        lower: &str,
        upper: &str,
        limit: usize,
        include_blob: bool,
    ) -> Result<Vec<Item>> {
        let mut rows = Vec::new();
        let mut start = None;
        let mut phases = HashMap::new();
        while rows.len() < limit {
            let mut query = self
                .table
                .query(pk)
                .key_condition_expression("pk = :pk AND sk BETWEEN :lower AND :upper")
                .expression_attribute_values(":lower", string(lower))
                .expression_attribute_values(":upper", string(upper))
                .limit(i32::try_from(limit - rows.len()).unwrap_or(i32::MAX))
                .set_exclusive_start_key(start);
            if !include_blob {
                query = query
                    .projection_expression("pk, sk, task_id, #stage")
                    .expression_attribute_names("#stage", "stage");
            }
            let page = query.send().await.map_err(sdk_error)?;
            for row in page.items.unwrap_or_default() {
                if self.visible(&row, &mut phases).await? {
                    rows.push(row);
                }
            }
            start = page.last_evaluated_key;
            if start.is_none() {
                break;
            }
        }
        Ok(rows)
    }

    async fn read_tasks(
        &self,
        pk: &str,
        read: i64,
        max: i64,
        limit: i64,
    ) -> Result<Vec<AllocatedTaskBytes>> {
        if read >= max || limit <= 0 {
            return Ok(Vec::new());
        }
        self.scan_tasks(pk, &task_sk(read + 1), &task_sk(max), limit as usize, true)
            .await?
            .into_iter()
            .map(|mut row| {
                Ok(AllocatedTaskBytes {
                    task_id: get_i64(&row, "task_id")?,
                    data: decode_task_bytes(&take_bytes(&mut row, DATA)?)
                        .map_err(MatchingTaskStoreError::from)?,
                })
            })
            .collect()
    }

    async fn queue_size(&self, pk: &str, ack: i64) -> Result<i64> {
        let Some(next) = ack.checked_add(1) else {
            return Ok(0);
        };
        let mut lower = task_sk(next);
        let mut total = 0;
        loop {
            let rows = self.scan_tasks(pk, &lower, LAST_TASK, 256, false).await?;
            total += rows.len() as i64;
            if rows.len() < 256 {
                return Ok(total);
            }
            let Some(next) = get_i64(&rows[255], "task_id")?.checked_add(1) else {
                return Ok(total);
            };
            lower = task_sk(next);
        }
    }

    async fn complete(&self, pk: &str, lower: &str, upper: &str, limit: usize) -> Result<usize> {
        let rows = self.scan_tasks(pk, lower, upper, limit, false).await?;
        let mut count = 0;
        for row in rows {
            let sk = get_str(&row, "sk")?;
            let stage = get_str(&row, "stage")?;
            // A concurrently removed row could already have been replaced.
            // Only remove the committed generation observed by this read.
            let delete = TransactWriteItem::builder()
                .delete(
                    Delete::builder()
                        .table_name(&self.table.name)
                        .set_key(Some(key(pk, sk)))
                        .condition_expression("#stage = :stage")
                        .expression_attribute_names("#stage", "stage")
                        .expression_attribute_values(":stage", string(stage))
                        .build()
                        .map_err(DynamoError::from)?,
                )
                .build();
            match self.table.transact(vec![delete]).await {
                Ok(()) => count += 1,
                Err(error) if error.canceled_at(0) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(count)
    }

    async fn scan_kind(
        &self,
        kind: &str,
        cursor: Option<Item>,
    ) -> Result<(Vec<Item>, Option<Item>)> {
        let page = self
            .table
            .client
            .scan()
            .table_name(&self.table.name)
            .consistent_read(true)
            .filter_expression("matching_kind = :kind")
            .expression_attribute_values(":kind", string(kind))
            .set_exclusive_start_key(cursor)
            .send()
            .await
            .map_err(sdk_error)?;
        Ok((page.items.unwrap_or_default(), page.last_evaluated_key))
    }
}

fn validate_key(queue: &TaskListKeyBytes) -> Result<()> {
    // The name is stored in task row metadata. Leave enough room for the blob,
    // even if the dynamic Go task-list limit is configured beyond its default.
    if queue.name.as_bytes().len() > 8 * 1024 {
        return Err(bad_input("DynamoDB queue name exceeds 8 KiB"));
    }
    Ok(())
}

fn queue_pk(queue: &TaskListKeyBytes) -> String {
    let mut identity = queue.domain_id.as_bytes().to_vec();
    identity.extend_from_slice(&queue.task_type.to_be_bytes());
    identity.extend_from_slice(queue.name.as_bytes());
    format!("matching#{}", digest(&identity))
}

fn task_sk(id: i64) -> String {
    format!("{TASK_PREFIX}{:016x}", ordered_i64(id))
}

fn digest(bytes: &[u8]) -> String {
    openssl::sha::sha256(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn decode_key(row: &mut Item) -> Result<TaskListKeyBytes> {
    let domain_id = Uuid::from_slice(&take_bytes(row, "domain_id")?)
        .map_err(|e| DynamoError::Data(e.to_string()))?;
    Ok(TaskListKeyBytes {
        domain_id,
        name: GoString::from(take_bytes(row, "queue_name")?),
        task_type: i32::try_from(get_i64(row, "task_type")?)
            .map_err(|e| DynamoError::Data(e.to_string()))?,
    })
}

fn decode_list(mut row: Item) -> Result<TaskListRecordBytes> {
    Ok(TaskListRecordBytes {
        range_id: get_i64(&row, RANGE)?,
        data: decode_task_list_bytes(&take_bytes(&mut row, DATA)?)
            .map_err(MatchingTaskStoreError::from)?,
    })
}

fn checked_blob(data: Vec<u8>) -> Result<Vec<u8>> {
    if data.len() > MAX_BLOB {
        return Err(bad_input("DynamoDB Matching blob exceeds 380 KiB"));
    }
    Ok(data)
}

fn fenced(queue: &TaskListKeyBytes, range: i64) -> BytesError {
    let mut message = b"Matching lease changed for task list ".to_vec();
    message.extend_from_slice(queue.name.as_bytes());
    message.extend_from_slice(
        format!(", type {}, expected range {range}", queue.task_type).as_bytes(),
    );
    BytesError::ConditionFailed {
        message: message.into(),
    }
}

fn bad_input(message: impl Into<String>) -> BytesError {
    BytesError::Backend {
        kind: BackendErrorKind::BadRequest,
        message: message.into(),
    }
}

impl From<DynamoError> for BytesError {
    fn from(error: DynamoError) -> Self {
        let kind = match &error {
            DynamoError::Timeout(_) => BackendErrorKind::Timeout,
            DynamoError::Unavailable(_) => BackendErrorKind::DbUnavailable,
            DynamoError::Busy(_) => BackendErrorKind::Throttled,
            DynamoError::Request(_) | DynamoError::Data(_) | DynamoError::Canceled(_) => {
                BackendErrorKind::Permanent
            }
        };
        Self::Backend {
            kind,
            message: error.to_string(),
        }
    }
}
