//! Domain replication queue and DLQ. Metadata revisions fence enqueue,
//! acknowledgement updates, and each bounded deletion transaction.
use std::collections::HashMap;

use aws_sdk_dynamodb::types::{Delete, Put, Select, TransactWriteItem};

use crate::history_contract::PersistenceError;

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, publish, sdk_error, string, take_bytes,
    DynamoError, DynamoTable, ABSENT,
};
use publish::{build_error, error, Result};

#[derive(Clone, Copy)]
pub(super) enum Queue {
    Main,
    Dlq,
}

#[derive(Default)]
struct Metadata {
    revision: Option<i64>,
    acks: HashMap<String, i64>,
}

impl Queue {
    fn pk(self) -> &'static str {
        match self {
            Self::Main => "domain-replication-queue",
            Self::Dlq => "domain-replication-dlq",
        }
    }

    async fn metadata(self, table: &DynamoTable) -> Result<Metadata> {
        let Some(mut item) = table.get(self.pk(), "meta").await.map_err(error)? else {
            return Ok(Metadata::default());
        };
        let revision = get_i64(&item, "revision").map_err(error)?;
        let acks = serde_json::from_slice(&take_bytes(&mut item, "acks").map_err(error)?)
            .map_err(|err| PersistenceError::InternalDataInconsistency(err.to_string()))?;
        Ok(Metadata {
            revision: Some(revision),
            acks,
        })
    }

    fn advance(self, table: &DynamoTable, meta: &Metadata) -> Result<TransactWriteItem> {
        let revision = next_id(meta.revision.unwrap_or_default())?;
        let mut row = key(self.pk(), "meta");
        row.insert("revision".into(), number(revision));
        row.insert(
            "acks".into(),
            binary(
                serde_json::to_vec(&meta.acks)
                    .map_err(|err| PersistenceError::Internal(err.to_string()))?,
            ),
        );
        let mut put = Put::builder().table_name(&table.name).set_item(Some(row));
        put = match meta.revision {
            Some(previous) => put
                .condition_expression("revision = :previous")
                .expression_attribute_values(":previous", number(previous)),
            None => put.condition_expression(ABSENT),
        };
        Ok(TransactWriteItem::builder()
            .put(put.build().map_err(build_error)?)
            .build())
    }

    pub(super) async fn enqueue(self, table: &DynamoTable, data: Vec<u8>) -> Result<i64> {
        for _ in 0..8 {
            let meta = self.metadata(table).await?;
            let output = table
                .query(self.pk())
                .key_condition_expression("pk = :pk AND begins_with(sk, :message)")
                .expression_attribute_values(":message", string("msg#"))
                .scan_index_forward(false)
                .limit(1)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            let mut tail = output
                .items()
                .first()
                .map(|row| get_i64(row, "id"))
                .transpose()
                .map_err(error)?
                .unwrap_or(-1);
            if matches!(self, Self::Main) {
                tail = meta.acks.values().copied().fold(tail, i64::max);
            }
            let id = next_id(tail)?;
            let mut row = key(self.pk(), &sort_key(id));
            row.insert("id".into(), number(id));
            row.insert("data".into(), binary(data.clone()));
            match table
                .transact(vec![
                    self.advance(table, &meta)?,
                    table.insert(row).map_err(error)?,
                ])
                .await
            {
                Ok(()) => return Ok(id),
                Err(err) if err.canceled_at(0) => continue,
                Err(err) => return Err(error(err)),
            }
        }
        Err(contention())
    }

    pub(super) async fn acks(self, table: &DynamoTable) -> Result<HashMap<String, i64>> {
        Ok(self.metadata(table).await?.acks)
    }

    pub(super) async fn update_ack(
        self,
        table: &DynamoTable,
        cluster: String,
        id: i64,
    ) -> Result<()> {
        for _ in 0..8 {
            let mut meta = self.metadata(table).await?;
            if meta.acks.get(&cluster).is_some_and(|level| *level >= id) {
                return Ok(());
            }
            meta.acks.insert(cluster.clone(), id);
            match table.transact(vec![self.advance(table, &meta)?]).await {
                Ok(()) => return Ok(()),
                Err(err) if err.canceled_at(0) => continue,
                Err(err) => return Err(error(err)),
            }
        }
        Err(contention())
    }

    pub(super) async fn read(
        self,
        table: &DynamoTable,
        begin: i64,
        end: i64,
        limit: usize,
    ) -> Result<Vec<(i64, Vec<u8>)>> {
        if begin >= end || limit == 0 {
            return Ok(Vec::new());
        }
        let begin = sort_key(begin + 1);
        let end = sort_key(end);
        let mut cursor = None;
        let mut rows = Vec::new();
        loop {
            let output = self
                .query_range(table, &begin, &end)
                .limit(i32::try_from(limit - rows.len()).unwrap_or(i32::MAX))
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for mut item in output.items.unwrap_or_default() {
                rows.push((
                    get_i64(&item, "id").map_err(error)?,
                    take_bytes(&mut item, "data").map_err(error)?,
                ));
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if rows.len() == limit || cursor.is_none() {
                return Ok(rows);
            }
        }
    }

    pub(super) async fn delete(self, table: &DynamoTable, begin: i64, end: i64) -> Result<()> {
        if begin >= end {
            return Ok(());
        }
        let begin = sort_key(begin + 1);
        let end = sort_key(end);
        let mut conflicts = 0;
        loop {
            let meta = self.metadata(table).await?;
            let output = self
                .query_range(table, &begin, &end)
                .projection_expression("sk")
                .limit(32)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            if output.items().is_empty() {
                return Ok(());
            }
            let mut writes = vec![self.advance(table, &meta)?];
            for row in output.items() {
                let sort = get_str(row, "sk").map_err(error)?;
                let delete = Delete::builder()
                    .table_name(&table.name)
                    .set_key(Some(key(self.pk(), sort)))
                    .build()
                    .map_err(build_error)?;
                writes.push(TransactWriteItem::builder().delete(delete).build());
            }
            match table.transact(writes).await {
                Ok(()) => conflicts = 0,
                Err(err) if err.canceled_at(0) && conflicts < 8 => conflicts += 1,
                Err(err) if err.canceled_at(0) => return Err(contention()),
                Err(err) => return Err(error(err)),
            }
        }
    }

    pub(super) async fn count(self, table: &DynamoTable) -> Result<i64> {
        let mut cursor = None;
        let mut count = 0_i64;
        loop {
            let output = table
                .query(self.pk())
                .key_condition_expression("pk = :pk AND begins_with(sk, :message)")
                .expression_attribute_values(":message", string("msg#"))
                .select(Select::Count)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            count = count
                .checked_add(i64::from(output.count()))
                .ok_or_else(overflow)?;
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(count);
            }
        }
    }

    fn query_range(
        self,
        table: &DynamoTable,
        begin: &str,
        end: &str,
    ) -> aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder {
        table
            .query(self.pk())
            .key_condition_expression("pk = :pk AND sk BETWEEN :begin AND :end")
            .expression_attribute_values(":begin", string(begin))
            .expression_attribute_values(":end", string(end))
    }
}

fn sort_key(id: i64) -> String {
    format!("msg#{:016x}", ordered_i64(id))
}

fn next_id(id: i64) -> Result<i64> {
    id.checked_add(1).ok_or_else(overflow)
}

fn overflow() -> PersistenceError {
    error(DynamoError::Data(
        "domain queue message ID or revision overflow".into(),
    ))
}

fn contention() -> PersistenceError {
    PersistenceError::ServiceBusy("concurrent domain queue mutations".into())
}
