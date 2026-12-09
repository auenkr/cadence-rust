use aws_sdk_dynamodb::types::{Delete, Put, TransactWriteItem};
use cadence_thrift::value::Struct;

use crate::history_contract::*;
use crate::history_task_sql::{HistoryTaskQuery, ReplicationDlqPage, ReplicationDlqQuery};
use crate::sqlblobs::{self, Encoding};

use super::super::publish::{
    decode, delete, digest, encode, error, load, shard_range, Publication, Result,
};
use super::super::{get_str, key, ordered_i64, sdk_error, string, DynamoError, Item, SIGN_BIT};
use super::{completion_partition, task_conflict, task_key, DynamoExecutionStore, MAX_ATTEMPTS};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const TRANSFER: HistoryTaskCategory = HistoryTaskCategory {
    category_type: 1,
    category_id: 1,
};
pub(super) const TIMER: HistoryTaskCategory = HistoryTaskCategory {
    category_type: 2,
    category_id: 2,
};
pub(super) const REPLICATION: HistoryTaskCategory = HistoryTaskCategory {
    category_type: 1,
    category_id: 3,
};

const TRANSACTION_LIMIT: usize = 100;

pub(super) fn task_query(
    shard: i32,
    category: HistoryTaskCategory,
    min: i64,
    max: i64,
    size: i32,
) -> HistoryTaskQuery {
    HistoryTaskQuery {
        shard_id: shard,
        category,
        min_task_id: min,
        max_task_id: max,
        min_timestamp_unix_nanos: min,
        max_timestamp_unix_nanos: max,
        page_size: size,
        ..Default::default()
    }
}

pub(super) fn encode_task(
    task_id: i64,
    task_type: i32,
    visibility_timestamp_unix_nanos: i64,
    value: cadence_thrift::Result<Struct>,
) -> Result<Task> {
    let data = value
        .and_then(|value| Encoding::ThriftRW.encode(&value))
        .map_err(codec_error)?;
    Ok(Task {
        task_id,
        task_type,
        visibility_timestamp_unix_nanos,
        data: DataBlob {
            data,
            encoding: Encoding::ThriftRW.as_str().into(),
        },
    })
}

pub(super) fn decode_task<T>(
    task: &Task,
    extract: fn(&Struct) -> cadence_thrift::Result<T>,
) -> Result<T> {
    Encoding::parse(&task.data.encoding)
        .and_then(|encoding| encoding.decode(&task.data.data))
        .and_then(|value| extract(&value))
        .map_err(codec_error)
}

fn codec_error(err: cadence_thrift::Error) -> PersistenceError {
    PersistenceError::InternalDataInconsistency(err.to_string())
}

pub(super) fn transfer_task(task: Task) -> Result<TransferTask> {
    let mut value = decode_task(&task, sqlblobs::transfer_task_from_struct)?;
    value.task_id = task.task_id;
    Ok(value)
}

pub(super) fn replication_task(task: Task) -> Result<ReplicationTask> {
    let mut value = decode_task(&task, sqlblobs::replication_task_from_struct)?;
    value.task_id = task.task_id;
    Ok(value)
}

pub(super) fn encode_replication_task(task: ReplicationTask) -> Result<Task> {
    encode_task(
        task.task_id,
        task.task_type,
        0,
        sqlblobs::replication_task_to_struct(&task),
    )
}

pub(super) fn failover_markers(markers: Vec<Task>) -> Result<Vec<Task>> {
    markers
        .into_iter()
        .map(|marker| {
            let mut task = replication_task(marker.clone())?;
            task.workflow_id.clear();
            task.run_id = "30000000-5000-f000-f000-000000000000".into();
            task.task_type = marker.task_type;
            task.first_event_id = -23;
            task.next_event_id = -23;
            task.scheduled_id = -23;
            task.event_store_version = 2;
            task.new_run_event_store_version = 2;
            task.branch_token.clear();
            task.new_run_branch_token.clear();
            task.creation_time_unix_nanos = marker.visibility_timestamp_unix_nanos;
            encode_replication_task(task)
        })
        .collect()
}

impl DynamoExecutionStore {
    pub(super) async fn create_legacy_tasks(
        &self,
        shard: i32,
        category: HistoryTaskCategory,
        tasks: Vec<Task>,
    ) -> Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }
        let range = shard_range(&self.table, shard).await?;
        self.create_tasks_at_range(shard, range, category, tasks)
            .await
    }

    pub(super) async fn create_tasks_at_range(
        &self,
        shard: i32,
        range: i64,
        category: HistoryTaskCategory,
        tasks: Vec<Task>,
    ) -> Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }
        self.create_history_tasks(CreateHistoryTasksRequest {
            shard_id: shard,
            range_id: range,
            tasks_by_category: BTreeMap::from([(category, tasks)]),
            ..Default::default()
        })
        .await
    }

    pub(super) async fn complete_task_keys(
        &self,
        shard: i32,
        category: &HistoryTaskCategory,
        keys: Vec<(i64, i64)>,
    ) -> Result<()> {
        let pk = completion_partition(shard, category);
        let keys: Vec<_> = keys
            .into_iter()
            .map(|(id, time)| (if category.category_type == 2 { time } else { 0 }, id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        for batch in keys.chunks(TRANSACTION_LIMIT) {
            let writes = batch
                .iter()
                .map(|position| {
                    let item = Put::builder()
                        .table_name(&self.table.name)
                        .set_item(Some(key(&pk, &task_key(*position))))
                        .build()
                        .map_err(DynamoError::from)
                        .map_err(error)?;
                    Ok(TransactWriteItem::builder().put(item).build())
                })
                .collect::<Result<Vec<_>>>()?;
            self.table.transact(writes).await.map_err(error)?;
        }
        Ok(())
    }

    pub(super) async fn complete_task_range(&self, mut query: HistoryTaskQuery) -> Result<u64> {
        if query.category == REPLICATION {
            query.min_task_id = i64::MIN;
        }
        let limited = query.page_size > 0;
        if !limited {
            query.page_size = TRANSACTION_LIMIT as i32;
        }
        let mut completed = 0;
        loop {
            let page = self.get_history_task_page(query.clone()).await?;
            completed += page.tasks.len() as u64;
            let keys = page
                .tasks
                .into_iter()
                .map(|task| (task.task_id, task.visibility_timestamp_unix_nanos))
                .collect();
            self.complete_task_keys(query.shard_id, &query.category, keys)
                .await?;
            if limited || page.next_page_token.is_empty() {
                return Ok(completed);
            }
            query.next_page_token = page.next_page_token;
        }
    }

    pub(super) async fn put_dlq_task(
        &self,
        shard: i32,
        source: &str,
        task: ReplicationTask,
    ) -> Result<()> {
        let pk = dlq_partition(shard, source);
        let sk = ordered_id(task.task_id);
        let task = encode_replication_task(task)?;
        for _ in 0..MAX_ATTEMPTS {
            if self.row(&pk, &sk).await?.is_some() {
                return Ok(());
            }
            let mut publication = Publication::unfenced(&self.table);
            publication.save(&pk, &sk, None, &task)?;
            match publication.publish().await {
                Ok(true) => return Ok(()),
                Ok(false) => continue,
                Err(err) if self.row(&pk, &sk).await.ok().flatten().is_some() => {
                    return if matches!(
                        err,
                        PersistenceError::Timeout(_) | PersistenceError::DbUnavailable(_)
                    ) {
                        Ok(())
                    } else {
                        Err(err)
                    };
                }
                Err(err) => return Err(err),
            }
        }
        Err(PersistenceError::ServiceBusy(
            "replication DLQ changed during publication".into(),
        ))
    }

    pub(super) async fn dlq_size(&self, shard: i32, source: &str) -> Result<i64> {
        let pk = dlq_partition(shard, source);
        let mut total = 0;
        let mut cursor = None;
        loop {
            let page = self
                .table
                .query(&pk)
                .select(aws_sdk_dynamodb::types::Select::Count)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            total += i64::from(page.count());
            cursor = page.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(total);
            }
        }
    }

    pub(super) async fn delete_dlq_task(&self, shard: i32, source: &str, id: i64) -> Result<()> {
        delete(&self.table, &dlq_partition(shard, source), &ordered_id(id)).await
    }

    pub(super) async fn dlq_page(
        &self,
        request: ReplicationDlqQuery,
    ) -> Result<ReplicationDlqPage> {
        let ReplicationDlqQuery {
            shard_id,
            source_cluster,
            read_level,
            max_read_level,
            page_size,
            next_page_token,
        } = request;
        if read_level > max_read_level || page_size <= 0 {
            return Err(PersistenceError::InvalidArgument(
                "invalid replication DLQ bounds or page size".into(),
            ));
        }
        if read_level == max_read_level {
            return Ok(ReplicationDlqPage::default());
        }
        let pk = dlq_partition(shard_id, &source_cluster);
        let cursor = if next_page_token.is_empty() {
            None
        } else {
            let id: i64 = decode(&next_page_token)
                .map_err(|err| PersistenceError::InvalidArgument(err.to_string()))?;
            if !(read_level..max_read_level).contains(&id) {
                return Err(PersistenceError::InvalidArgument(
                    "replication DLQ cursor outside requested bounds".into(),
                ));
            }
            Some(key(&pk, &ordered_id(id)))
        };
        let page = self
            .dlq_range(&pk, read_level, max_read_level - 1)
            .set_exclusive_start_key(cursor)
            .limit(page_size)
            .send()
            .await
            .map_err(sdk_error)
            .map_err(error)?;
        let mut tasks = Vec::new();
        for row in page.items.unwrap_or_default() {
            tasks.push(replication_task(load(&self.table, row).await?)?);
        }
        let next_page_token = page
            .last_evaluated_key
            .filter(|key| !key.is_empty())
            .map(|row| id_from_row(&row).and_then(|id| encode(&id)))
            .transpose()?
            .unwrap_or_default();
        Ok(ReplicationDlqPage {
            tasks,
            next_page_token,
        })
    }

    pub(super) async fn delete_dlq_range(
        &self,
        shard: i32,
        source: &str,
        min: i64,
        last: i64,
        size: i32,
    ) -> Result<u64> {
        let pk = dlq_partition(shard, source);
        let mut remaining = u64::try_from(size)
            .ok()
            .filter(|size| *size > 0)
            .unwrap_or(u64::MAX);
        let mut deleted = 0;
        let mut cursor = None;
        while remaining > 0 && min <= last {
            let page = self
                .dlq_range(&pk, min, last)
                .projection_expression("sk")
                .set_exclusive_start_key(cursor)
                .limit(remaining.min(TRANSACTION_LIMIT as u64) as i32)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            let writes = page
                .items()
                .iter()
                .map(|row| {
                    let sk = get_str(row, "sk").map_err(error)?;
                    let item = Delete::builder()
                        .table_name(&self.table.name)
                        .set_key(Some(key(&pk, sk)))
                        .build()
                        .map_err(DynamoError::from)
                        .map_err(error)?;
                    Ok(TransactWriteItem::builder().delete(item).build())
                })
                .collect::<Result<Vec<_>>>()?;
            let count = writes.len() as u64;
            if count != 0 {
                self.table.transact(writes).await.map_err(error)?;
            }
            remaining -= count;
            deleted += count;
            cursor = page.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        Ok(deleted)
    }

    fn dlq_range(
        &self,
        pk: &str,
        min: i64,
        last: i64,
    ) -> aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder {
        self.table
            .query(pk)
            .key_condition_expression("pk = :pk AND sk BETWEEN :min AND :last")
            .expression_attribute_values(":min", string(ordered_id(min)))
            .expression_attribute_values(":last", string(ordered_id(last)))
    }

    pub(super) async fn write_cross_tasks(
        &self,
        shard: i32,
        tasks: Vec<CrossClusterTask>,
    ) -> Result<()> {
        let mut unique = BTreeMap::new();
        for reference in tasks {
            let task = encode_task(
                reference.transfer_task.task_id,
                reference.transfer_task.task_type,
                0,
                sqlblobs::cross_cluster_task_to_struct(&reference),
            )?;
            let id = task.task_id;
            if unique
                .insert((reference.target_cluster, id), task.clone())
                .is_some_and(|old| old != task)
            {
                return Err(task_conflict((0, id)));
            }
        }
        if unique.is_empty() {
            return Ok(());
        }
        let payload: Vec<_> = unique
            .iter()
            .map(|((target, _), task)| (target, task))
            .collect();
        let pk = cross_partition(shard);
        let sk = format!("batch#{}", digest(&encode(&payload)?));
        for _ in 0..MAX_ATTEMPTS {
            if self.row(&pk, &sk).await?.is_some() {
                return Ok(());
            }
            let revision = self.row(&pk, "revision").await?;
            let mut cursor = None;
            loop {
                let (batches, next) = self.cross_page(&pk, cursor).await?;
                for row in batches {
                    let batch: Vec<(String, Task)> = load(&self.table, row).await?;
                    for (target, task) in batch {
                        let id = task.task_id;
                        if unique.get(&(target, id)).is_some_and(|new| *new != task) {
                            return Err(task_conflict((0, id)));
                        }
                    }
                }
                cursor = next;
                if cursor.is_none() {
                    break;
                }
            }
            let mut publication = Publication::unfenced(&self.table);
            publication.save(&pk, "revision", revision.as_ref(), &())?;
            publication.save(&pk, &sk, None, &payload)?;
            match publication.publish().await {
                Ok(true) => return Ok(()),
                Ok(false) => continue,
                Err(err) => {
                    return match self.row(&pk, &sk).await {
                        Ok(Some(_)) => Ok(()),
                        _ => Err(err),
                    };
                }
            }
        }
        Err(PersistenceError::ServiceBusy(
            "cross-cluster task queue changed during publication".into(),
        ))
    }

    pub(super) async fn read_cross_tasks(
        &self,
        shard: i32,
        min: i64,
        max: i64,
        size: i32,
    ) -> Result<Vec<CrossClusterTask>> {
        if size <= 0 {
            return Err(PersistenceError::InvalidArgument(
                "task page size must be positive".into(),
            ));
        }
        let pk = cross_partition(shard);
        let ack = self.cross_ack_partition(shard);
        let mut cursor = None;
        let mut pending = BTreeMap::new();
        loop {
            let (batches, next) = self.cross_page(&pk, cursor).await?;
            for row in batches {
                let batch: Vec<(String, Task)> = load(&self.table, row).await?;
                for (target, task) in batch {
                    let id = task.task_id;
                    if target == self.target_cluster
                        && (min..max).contains(&id)
                        && self.row(&ack, &ordered_id(id)).await?.is_none()
                    {
                        pending.insert(id, task);
                        if pending.len() > size as usize {
                            pending.pop_last();
                        }
                    }
                }
            }
            cursor = next;
            if cursor.is_none() {
                break;
            }
        }
        pending
            .into_values()
            .map(|task| {
                let transfer_task = transfer_task(task)?;
                Ok(CrossClusterTask {
                    transfer_task,
                    target_cluster: self.target_cluster.clone(),
                })
            })
            .collect()
    }

    pub(super) async fn complete_cross_task(&self, shard: i32, id: i64) -> Result<()> {
        self.table
            .client
            .put_item()
            .table_name(&self.table.name)
            .set_item(Some(key(&self.cross_ack_partition(shard), &ordered_id(id))))
            .send()
            .await
            .map_err(sdk_error)
            .map_err(error)?;
        Ok(())
    }

    fn cross_ack_partition(&self, shard: i32) -> String {
        format!(
            "history-cross-ack#{shard}#{}",
            digest(self.target_cluster.as_bytes())
        )
    }

    async fn cross_page(
        &self,
        pk: &str,
        cursor: Option<Item>,
    ) -> Result<(Vec<Item>, Option<Item>)> {
        let page = self
            .table
            .query(pk)
            .key_condition_expression("pk = :pk AND begins_with(sk, :batch)")
            .expression_attribute_values(":batch", string("batch#"))
            .set_exclusive_start_key(cursor)
            .send()
            .await
            .map_err(sdk_error)
            .map_err(error)?;
        Ok((
            page.items.unwrap_or_default(),
            page.last_evaluated_key.filter(|key| !key.is_empty()),
        ))
    }
}

fn cross_partition(shard: i32) -> String {
    format!("history-cross-batches#{shard}")
}

fn dlq_partition(shard: i32, source: &str) -> String {
    format!(
        "history-replication-dlq#{shard}#{}",
        digest(source.as_bytes())
    )
}

fn ordered_id(id: i64) -> String {
    format!("{:016x}", ordered_i64(id))
}

fn id_from_row(row: &Item) -> Result<i64> {
    let hex = get_str(row, "sk").map_err(error)?;
    let id = u64::from_str_radix(hex, 16)
        .map_err(|err| PersistenceError::InternalDataInconsistency(err.to_string()))?;
    Ok((id ^ SIGN_BIT) as i64)
}
