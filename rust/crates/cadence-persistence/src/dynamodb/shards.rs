use async_trait::async_trait;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::types::ReturnValuesOnConditionCheckFailure;

use crate::history_sql::{HistoryPersistenceError as Error, ShardRow, ShardStore};

use super::{
    binary, get_i64, get_str, key, number, sdk_error, string, take_bytes, DynamoError, DynamoTable,
    Item, ABSENT,
};

pub(super) const RANGE: &str = "range_id";
const SHARD: &str = "shard";

#[derive(Clone, Debug)]
pub struct DynamoShardStore {
    table: DynamoTable,
}

impl DynamoShardStore {
    pub fn new(table: DynamoTable) -> Self {
        Self { table }
    }

    async fn put(&self, row: ShardRow, previous_range_id: Option<i64>) -> Result<(), Error> {
        let shard_id = row.shard_id;
        let range_id = row.range_id;
        let mut item = shard_key(shard_id);
        item.insert(RANGE.into(), number(range_id));
        item.insert("data".into(), binary(row.data));
        item.insert("encoding".into(), string(row.data_encoding));
        let mut request = self
            .table
            .client
            .put_item()
            .table_name(&self.table.name)
            .set_item(Some(item))
            .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld);
        request = match previous_range_id {
            Some(previous) => request
                .condition_expression("range_id = :previous")
                .expression_attribute_values(":previous", number(previous)),
            None => request.condition_expression(ABSENT),
        };
        match request.send().await {
            Ok(_) => Ok(()),
            Err(error) => {
                let Some(PutItemError::ConditionalCheckFailedException(failure)) =
                    error.as_service_error()
                else {
                    return Err(shard_error(sdk_error(error)));
                };
                let current_range_id = failure
                    .item()
                    .map(|item| get_i64(item, RANGE))
                    .transpose()
                    .map_err(shard_error)?;
                match previous_range_id {
                    Some(previous_range_id) => Err(Error::ShardOwnershipLost {
                        shard_id, previous_range_id, current_range_id: current_range_id.unwrap_or_default(),
                    }),
                    None => Err(Error::AlreadyExists(format!(
                        "Shard already exists in executions table.  ShardId: {shard_id}, request_range_id: {range_id}, actual_range_id : {}",
                        current_range_id.unwrap_or_default()
                    ))),
                }
            }
        }
    }
}

pub(super) fn shard_key(shard_id: i32) -> Item {
    key(&format!("{SHARD}#{shard_id}"), SHARD)
}

fn shard_error(error: DynamoError) -> Error {
    match error {
        DynamoError::Busy(_) | DynamoError::Timeout(_) | DynamoError::Unavailable(_) => {
            Error::ServiceBusy(error.to_string())
        }
        DynamoError::Data(_) => Error::InternalDataInconsistency(error.to_string()),
        _ => Error::Internal(error.to_string()),
    }
}

#[async_trait]
impl ShardStore for DynamoShardStore {
    async fn create_shard(&self, row: ShardRow) -> Result<(), Error> {
        self.put(row, None).await
    }

    async fn get_shard(&self, shard_id: i32) -> Result<ShardRow, Error> {
        let mut item = self
            .table
            .get(&format!("{SHARD}#{shard_id}"), SHARD)
            .await
            .map_err(shard_error)?
            .ok_or_else(|| Error::EntityNotExists(format!("shard {shard_id} does not exist")))?;
        Ok(ShardRow {
            shard_id,
            range_id: get_i64(&item, RANGE).map_err(shard_error)?,
            data_encoding: get_str(&item, "encoding").map_err(shard_error)?.to_owned(),
            data: take_bytes(&mut item, "data").map_err(shard_error)?,
        })
    }

    async fn update_shard(&self, row: ShardRow, previous_range_id: i64) -> Result<(), Error> {
        self.put(row, Some(previous_range_id)).await
    }
}
