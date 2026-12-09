use crate::config_store::{ConfigStoreRow, ConfigWriteError};

use super::publish::{load_row_data, Publication};
use super::{get_i64, get_str, key, number, sdk_error, string, DynamoTable};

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
        let Some(row) = output.items.unwrap_or_default().pop() else {
            return Ok(None);
        };
        Ok(Some(ConfigStoreRow {
            version: get_i64(&row, "version")?,
            encoding: get_str(&row, "encoding")?.to_owned(),
            data: load_row_data(&self.table, row).await?,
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
        item.insert("encoding".into(), string(&row.encoding));
        let mut publication = Publication::unfenced(&self.table);
        publication
            .save_row_data(&mut item, row.data.clone())
            .map_err(write_error)?;
        publication.add(self.table.insert(item).map_err(write_error)?);
        let result = publication.publish_rows().await.map_err(write_error)?;
        result.map_err(|error| {
            if error.canceled_at(0) {
                ConfigWriteError::ConditionFailed(format!(
                    "config row type {row_type} version {} already exists",
                    row.version
                ))
            } else {
                write_error(error)
            }
        })
    }
}

fn write_error(error: impl std::fmt::Display) -> ConfigWriteError {
    ConfigWriteError::Other(error.to_string())
}

fn config_partition(row_type: i32) -> String {
    format!("config#{row_type}")
}
