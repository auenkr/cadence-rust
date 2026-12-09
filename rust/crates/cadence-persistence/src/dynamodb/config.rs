use crate::config_store::{ConfigStoreRow, ConfigWriteError};

use super::{binary, get_i64, get_str, key, number, sdk_error, string, take_bytes, DynamoTable};

/// Versioned dynamic and operational config rows. A row's logical version is
/// its ordering key and an existing version cannot be overwritten.
#[derive(Clone, Debug)]
pub struct DynamoConfigStore {
    table: DynamoTable,
}

impl DynamoConfigStore {
    pub fn new(table: DynamoTable) -> Self {
        Self { table }
    }

    pub async fn fetch_latest_config(
        &self,
        row_type: i32,
    ) -> super::Result<Option<ConfigStoreRow>> {
        let output = self
            .table
            .query(&config_partition(row_type))
            .scan_index_forward(false)
            .limit(1)
            .send()
            .await
            .map_err(sdk_error)?;
        let Some(mut row) = output.items.unwrap_or_default().pop() else {
            return Ok(None);
        };
        Ok(Some(ConfigStoreRow {
            version: get_i64(&row, "version")?,
            encoding: get_str(&row, "encoding")?.to_owned(),
            data: take_bytes(&mut row, "data")?,
        }))
    }

    pub async fn insert_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> Result<(), ConfigWriteError> {
        let mut item = key(
            &config_partition(row_type),
            &format!("{:016x}", super::ordered_i64(row.version)),
        );
        item.insert("version".into(), number(row.version));
        item.insert("data".into(), binary(row.data.clone()));
        item.insert("encoding".into(), string(&row.encoding));
        let put = self
            .table
            .insert(item)
            .map_err(|error| ConfigWriteError::Other(error.to_string()))?;
        self.table.transact(vec![put]).await.map_err(|error| {
            if error.canceled_at(0) {
                ConfigWriteError::ConditionFailed(format!(
                    "config row type {row_type} version {} already exists",
                    row.version
                ))
            } else {
                ConfigWriteError::Other(error.to_string())
            }
        })
    }
}

fn config_partition(row_type: i32) -> String {
    format!("config#{row_type}")
}
