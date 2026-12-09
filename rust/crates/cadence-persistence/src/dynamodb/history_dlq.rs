//! Per-domain transfer and timer dead letters, separate from replication DLQ.
use crate::{
    history_contract::{DataBlob, PersistenceError},
    history_task_dlq_cassandra::{DlqAck, DlqKey, DlqPartition, DlqTask, DlqTaskWrite},
};

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, publish, sdk_error, string, take_bytes,
    DynamoTable, Item, ABSENT,
};
use publish::{error, Result};

#[derive(Clone, Debug)]
pub struct DynamoHistoryTaskDlqStore {
    table: DynamoTable,
}

impl DynamoHistoryTaskDlqStore {
    pub fn new(table: DynamoTable) -> Self {
        Self { table }
    }

    pub async fn insert_task(
        &self,
        partition: DlqPartition<'_>,
        row: DlqTaskWrite<'_>,
    ) -> Result<()> {
        let mut item = key(&partition_key(partition)?, &task_sort_key(row.task.key));
        set_level(&mut item, row.task.key);
        item.insert("data".into(), binary(row.task.payload.data));
        item.insert("encoding".into(), string(row.task.payload.encoding));
        item.insert("workflow_id".into(), string(row.workflow_id));
        item.insert("run_id".into(), string(row.run_id));
        item.insert("version".into(), number(row.version));
        self.put(item, false).await
    }

    pub async fn read_tasks(
        &self,
        partition: DlqPartition<'_>,
        min: DlqKey,
        max: DlqKey,
        size: i32,
        token: &[u8],
    ) -> Result<(Vec<DlqTask>, Vec<u8>)> {
        let min = task_sort_key(min);
        let max = task_sort_key(max);
        if size <= 0 || min >= max {
            return Ok((Vec::new(), Vec::new()));
        }
        let partition = partition_key(partition)?;
        let mut cursor = if token.is_empty() {
            None
        } else {
            let sort = std::str::from_utf8(token).map_err(invalid)?;
            if sort.len() != min.len() || sort < min.as_str() || sort >= max.as_str() {
                return Err(invalid("History task DLQ cursor outside supplied bounds"));
            }
            Some(key(&partition, sort))
        };
        let mut rows = Vec::new();
        loop {
            let output = self
                .table
                .query(&partition)
                .key_condition_expression("pk = :pk AND sk BETWEEN :min AND :max")
                .expression_attribute_values(":min", string(&min))
                .expression_attribute_values(":max", string(&max))
                .limit(size - rows.len() as i32)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for mut item in output.items.unwrap_or_default() {
                if get_str(&item, "sk").map_err(error)? == max {
                    return Ok((rows, Vec::new()));
                }
                rows.push(DlqTask {
                    key: read_level(&item)?,
                    payload: DataBlob {
                        data: take_bytes(&mut item, "data").map_err(error)?,
                        encoding: get_str(&item, "encoding").map_err(error)?.to_owned(),
                    },
                });
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if rows.len() == size as usize || cursor.is_none() {
                let token = cursor
                    .map(|key| {
                        get_str(&key, "sk")
                            .map(str::as_bytes)
                            .map(<[u8]>::to_vec)
                            .map_err(error)
                    })
                    .transpose()?
                    .unwrap_or_default();
                return Ok((rows, token));
            }
        }
    }

    pub async fn delete_tasks(&self, partition: DlqPartition<'_>, max: DlqKey) -> Result<()> {
        let partition = partition_key(partition)?;
        let max = task_sort_key(max);
        let mut cursor = None;
        loop {
            let output = self
                .table
                .query(&partition)
                .key_condition_expression("pk = :pk AND sk < :max")
                .expression_attribute_values(":max", string(&max))
                .projection_expression("sk")
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for item in output.items.unwrap_or_default() {
                publish::delete(
                    &self.table,
                    &partition,
                    get_str(&item, "sk").map_err(error)?,
                )
                .await?;
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    pub async fn read_acks(
        &self,
        shard: i32,
        domain: &str,
        scope: &str,
        name: &str,
    ) -> Result<Vec<DlqAck>> {
        let partition = ack_partition(shard);
        let mut cursor = None;
        let mut rows = Vec::new();
        loop {
            let output = self
                .table
                .query(&partition)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for item in output.items.unwrap_or_default() {
                let row_domain = get_str(&item, "domain").map_err(error)?;
                let row_scope = get_str(&item, "scope").map_err(error)?;
                let row_name = get_str(&item, "name").map_err(error)?;
                if !domain.is_empty()
                    && (domain != row_domain
                        || (!scope.is_empty()
                            && !name.is_empty()
                            && (scope != row_scope || name != row_name)))
                {
                    continue;
                }
                rows.push(DlqAck {
                    domain_id: row_domain.to_owned(),
                    scope: row_scope.to_owned(),
                    name: row_name.to_owned(),
                    category: i32::try_from(get_i64(&item, "category").map_err(error)?)
                        .map_err(invalid)?,
                    key: read_level(&item)?,
                });
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(rows);
            }
        }
    }

    pub async fn write_ack(
        &self,
        partition: DlqPartition<'_>,
        level: DlqKey,
        if_not_exists: bool,
    ) -> Result<()> {
        let mut item = key(
            &ack_partition(partition.shard_id),
            &partition_identity(partition)?,
        );
        item.insert("domain".into(), string(partition.domain_id));
        item.insert("scope".into(), string(partition.scope));
        item.insert("name".into(), string(partition.name));
        item.insert("category".into(), number(i64::from(partition.category)));
        set_level(&mut item, level);
        self.put(item, if_not_exists).await
    }

    async fn put(&self, item: Item, if_not_exists: bool) -> Result<()> {
        let mut put = self
            .table
            .client
            .put_item()
            .table_name(&self.table.name)
            .set_item(Some(item));
        if if_not_exists {
            put = put.condition_expression(ABSENT);
        }
        match put.send().await {
            Ok(_) => Ok(()),
            Err(err)
                if if_not_exists
                    && err
                        .as_service_error()
                        .is_some_and(|err| err.is_conditional_check_failed_exception()) =>
            {
                Ok(())
            }
            Err(err) => Err(error(sdk_error(err))),
        }
    }
}

fn partition_key(partition: DlqPartition<'_>) -> Result<String> {
    Ok(format!(
        "history-dlq#{}#{}",
        partition.shard_id,
        partition_identity(partition)?
    ))
}

fn partition_identity(partition: DlqPartition<'_>) -> Result<String> {
    let bytes = serde_json::to_vec(&(
        partition.domain_id,
        partition.scope,
        partition.name,
        partition.category,
    ))
    .map_err(invalid)?;
    Ok(crate::dynamodb::publish::digest(&bytes))
}

fn ack_partition(shard: i32) -> String {
    format!("history-dlq-ack#{shard}")
}

fn task_sort_key(key: DlqKey) -> String {
    format!(
        "{:x}#{:016x}#{:016x}",
        u8::from(key.scheduled_nanos.is_some()),
        ordered_i64(key.scheduled_nanos.unwrap_or_default()),
        ordered_i64(key.task_id)
    )
}

fn set_level(item: &mut Item, key: DlqKey) {
    item.insert("task_id".into(), number(key.task_id));
    if let Some(nanos) = key.scheduled_nanos {
        item.insert("scheduled_nanos".into(), number(nanos));
    }
}

fn read_level(item: &Item) -> Result<DlqKey> {
    Ok(DlqKey {
        scheduled_nanos: item
            .contains_key("scheduled_nanos")
            .then(|| get_i64(item, "scheduled_nanos").map_err(error))
            .transpose()?,
        task_id: get_i64(item, "task_id").map_err(error)?,
    })
}

fn invalid(reason: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::InvalidPersistenceRequest(reason.to_string())
}
