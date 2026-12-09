//! Basic visibility stored in one domain partition. A run pointer and its
//! start-time ordered row change in the same transaction.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::types::{Delete, Put, TransactWriteItem};
use uuid::Uuid;

use crate::visibility_reader::{
    VisibilityError as Error, VisibilityFilter, VisibilityRow, VisibilityStore,
};

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, sdk_error, string, take_bytes,
    BlockingDriver, DynamoError, DynamoTable, Item, ABSENT,
};

const EXPIRES_AT: &str = "expires_at";
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub struct DynamoVisibilityStore {
    table: DynamoTable,
    driver: BlockingDriver,
}

impl DynamoVisibilityStore {
    pub fn new(table: DynamoTable) -> std::io::Result<Self> {
        Ok(Self {
            table,
            driver: BlockingDriver::new()?,
        })
    }

    pub async fn record_started(
        &self,
        domain: &str,
        row: VisibilityRow,
        ttl: Duration,
    ) -> Result<()> {
        self.record(domain, row, ttl, false).await
    }

    pub async fn record_closed(
        &self,
        domain: &str,
        row: VisibilityRow,
        ttl: Duration,
    ) -> Result<()> {
        self.record(domain, row, ttl, true).await
    }

    async fn record(
        &self,
        domain: &str,
        mut row: VisibilityRow,
        ttl: Duration,
        closed: bool,
    ) -> Result<()> {
        if (
            row.close_time_us.is_some(),
            row.close_status.is_some(),
            row.history_length.is_some(),
        ) != (closed, closed, closed)
        {
            return Err(Error::BadRequest(
                "invalid visibility closure fields".into(),
            ));
        }
        let partition = partition(domain)?;
        row.run_id = canonical_id(&row.run_id)?;
        let pointer_key = format!("run#{}", row.run_id);
        let index = format!("{}{}", index_prefix(closed, row.start_time_us), row.run_id);
        let expires_at =
            now_seconds().saturating_add(i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX));
        let mut indexed_row = key(&partition, &index);
        let memo = std::mem::take(&mut row.memo);
        indexed_row.insert("memo".into(), binary(memo));
        indexed_row.insert(
            "data".into(),
            binary(serde_json::to_vec(&row).map_err(data_error)?),
        );
        indexed_row.insert(EXPIRES_AT.into(), number(expires_at));
        let mut pointer = key(&partition, &pointer_key);
        pointer.insert("index_key".into(), string(&index));
        pointer.insert("revision".into(), string(Uuid::new_v4().to_string()));
        pointer.insert(EXPIRES_AT.into(), number(expires_at));

        for _ in 0..4 {
            let previous = self
                .table
                .get(&partition, &pointer_key)
                .await
                .map_err(driver_error)?;
            if !closed && previous.is_some() {
                return Ok(());
            }
            let replace_index = Put::builder()
                .table_name(&self.table.name)
                .set_item(Some(indexed_row.clone()))
                .build()
                .map_err(data_error)?;
            let mut writes = vec![
                self.put(pointer.clone(), previous.as_ref())?,
                TransactWriteItem::builder().put(replace_index).build(),
            ];
            if let Some(previous) = previous.as_ref() {
                let old_index = get_str(previous, "index_key").map_err(driver_error)?;
                if old_index != index {
                    writes.push(self.delete(&partition, old_index, None)?);
                }
            }
            match self.table.transact(writes).await {
                Ok(()) => return Ok(()),
                Err(error) if error.canceled_at(0) => continue,
                Err(error) => return Err(driver_error(error)),
            }
        }
        Err(Error::ServiceBusy("concurrent visibility writes".into()))
    }

    fn put(&self, row: Item, previous: Option<&Item>) -> Result<TransactWriteItem> {
        let mut put = Put::builder()
            .table_name(&self.table.name)
            .set_item(Some(row));
        if let Some(previous) = previous {
            put = put
                .condition_expression("revision = :old")
                .expression_attribute_values(
                    ":old",
                    string(get_str(previous, "revision").map_err(driver_error)?),
                );
        } else {
            put = put.condition_expression(ABSENT);
        }
        Ok(TransactWriteItem::builder()
            .put(put.build().map_err(data_error)?)
            .build())
    }

    fn delete(
        &self,
        partition: &str,
        sort: &str,
        previous: Option<&Item>,
    ) -> Result<TransactWriteItem> {
        let mut delete = Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(partition, sort)));
        if let Some(previous) = previous {
            delete = delete
                .condition_expression("revision = :old")
                .expression_attribute_values(
                    ":old",
                    string(get_str(previous, "revision").map_err(driver_error)?),
                );
        }
        Ok(TransactWriteItem::builder()
            .delete(delete.build().map_err(data_error)?)
            .build())
    }

    pub async fn delete_run(&self, domain: &str, run: &str) -> Result<()> {
        let partition = partition(domain)?;
        let pointer_key = format!("run#{}", canonical_id(run)?);
        for _ in 0..4 {
            let Some(previous) = self
                .table
                .get(&partition, &pointer_key)
                .await
                .map_err(driver_error)?
            else {
                return Ok(());
            };
            let index = get_str(&previous, "index_key").map_err(driver_error)?;
            let writes = vec![
                self.delete(&partition, &pointer_key, Some(&previous))?,
                self.delete(&partition, index, None)?,
            ];
            match self.table.transact(writes).await {
                Ok(()) => return Ok(()),
                Err(error) if error.canceled_at(0) => continue,
                Err(error) => return Err(driver_error(error)),
            }
        }
        Err(Error::ServiceBusy("concurrent visibility writes".into()))
    }

    async fn select_rows(&self, filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>> {
        let partition = partition(&filter.domain_id)?;
        if filter.page_size <= 0 || filter.min_start_time_us > filter.max_start_time_us {
            return Ok(Vec::new());
        }
        let lower = index_prefix(filter.closed, filter.max_start_time_us);
        let upper = format!("{}~", index_prefix(filter.closed, filter.min_start_time_us));
        let mut cursor = if filter.run_id.is_empty() {
            None
        } else {
            let run = canonical_id(&filter.run_id)?;
            Some(key(&partition, &format!("{lower}{run}")))
        };
        let mut rows = Vec::new();
        let page_size = usize::try_from(filter.page_size).unwrap_or(usize::MAX);
        loop {
            let output = self
                .table
                .query(&partition)
                .key_condition_expression("pk = :pk AND sk BETWEEN :lower AND :upper")
                .expression_attribute_values(":lower", string(&lower))
                .expression_attribute_values(":upper", string(&upper))
                .filter_expression("expires_at > :now")
                .expression_attribute_values(":now", number(now_seconds()))
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(driver_error)?;
            for item in output.items.unwrap_or_default() {
                let row = decode(item)?;
                if filter
                    .workflow_id
                    .as_ref()
                    .is_none_or(|id| row.workflow_id == *id)
                    && filter
                        .workflow_type_name
                        .as_ref()
                        .is_none_or(|name| row.workflow_type_name == *name)
                    && filter
                        .close_status
                        .is_none_or(|status| Some(status) == row.close_status)
                {
                    rows.push(row);
                    if rows.len() == page_size {
                        return Ok(rows);
                    }
                }
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(rows);
            }
        }
    }
}

impl VisibilityStore for DynamoVisibilityStore {
    fn admin_delete(&self, domain: &str, run: &str) -> Result<()> {
        self.driver.run(self.delete_run(domain, run))
    }

    fn select(&self, filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>> {
        self.driver.run(self.select_rows(filter))
    }

    fn get_closed(&self, domain: &str, run: &str) -> Result<Option<VisibilityRow>> {
        let partition = partition(domain)?;
        let pointer_key = format!("run#{}", canonical_id(run)?);
        self.driver.run(async {
            let Some(pointer) = self
                .table
                .get(&partition, &pointer_key)
                .await
                .map_err(driver_error)?
            else {
                return Ok(None);
            };
            let index = get_str(&pointer, "index_key").map_err(driver_error)?;
            if !index.starts_with("closed#") {
                return Ok(None);
            }
            let Some(row) = self
                .table
                .get(&partition, index)
                .await
                .map_err(driver_error)?
            else {
                return Ok(None);
            };
            if get_i64(&row, EXPIRES_AT).map_err(driver_error)? <= now_seconds() {
                return Ok(None);
            }
            decode(row).map(Some)
        })
    }
}

fn index_prefix(closed: bool, time: i64) -> String {
    let state = if closed { "closed" } else { "open" };
    format!("{state}#{:016x}#", !ordered_i64(time))
}

fn partition(domain: &str) -> Result<String> {
    Ok(format!("visibility#{}", canonical_id(domain)?))
}

fn canonical_id(id: &str) -> Result<String> {
    Uuid::parse_str(id)
        .map(|id| id.to_string())
        .map_err(|error| Error::BadRequest(error.to_string()))
}

fn decode(mut item: Item) -> Result<VisibilityRow> {
    let mut row: VisibilityRow =
        serde_json::from_slice(&take_bytes(&mut item, "data").map_err(driver_error)?)
            .map_err(data_error)?;
    row.memo = take_bytes(&mut item, "memo").map_err(driver_error)?;
    Ok(row)
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn data_error(error: impl std::fmt::Display) -> Error {
    Error::Internal(error.to_string())
}

fn driver_error(error: DynamoError) -> Error {
    match error {
        DynamoError::Busy(message) => Error::ServiceBusy(message),
        DynamoError::Unavailable(message) => Error::DbUnavailable(message),
        DynamoError::Timeout(message) => Error::Timeout(message),
        error => data_error(error),
    }
}
