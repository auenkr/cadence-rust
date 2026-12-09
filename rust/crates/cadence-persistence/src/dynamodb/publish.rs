//! Immutable payload chunks and the small transaction that publishes them.
use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Put, TransactWriteItem, Update};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use uuid::Uuid;

use crate::history_contract::PersistenceError as Error;

use super::{
    binary, get_i64, get_str, key, number, sdk_error, shards, string, take_bytes, DynamoError,
    DynamoTable, Item, ABSENT,
};

use super::staging::{self, Cutoffs, Guard, ABANDONED, PAGE_SIZE, RECOVERABLE};

pub(super) type Result<T> = std::result::Result<T, Error>;

const CHUNK_BYTES: usize = 256 * 1024;
const CHUNKS_PER_WRITE: usize = 12;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
const ROW_BYTES: usize = 400 * 1024;
const ROW_OVERHEAD_BYTES: usize = 1024;
pub(super) const GUARD: &str = "guard";
pub(super) const STAGING: &str = "staging";
pub(super) const COMMITTED: &str = "committed";
pub(super) const REVISION: &str = "revision";
const STAGE_GUARD: Guard = Guard {
    pending: STAGING,
    opened: "opened",
};

#[derive(Serialize, Deserialize)]
struct PayloadRef {
    stage: String,
    slot: usize,
    bytes: usize,
    checksum: [u8; 32],
}

pub(super) struct Publication<'a> {
    table: &'a DynamoTable,
    stage: String,
    actions: Vec<TransactWriteItem>,
    reservations: Vec<[TransactWriteItem; 3]>,
    payloads: Vec<Vec<u8>>,
}

impl<'a> Publication<'a> {
    pub(super) fn new(table: &'a DynamoTable, shard: i32, range: i64) -> Result<Self> {
        let fence = ConditionCheck::builder()
            .table_name(&table.name)
            .set_key(Some(shards::shard_key(shard)))
            .condition_expression("range_id = :range")
            .expression_attribute_values(":range", number(range))
            .build()
            .map_err(build_error)?;
        let mut publication = Self::unfenced(table);
        publication.add(TransactWriteItem::builder().condition_check(fence).build());
        Ok(publication)
    }

    pub(super) fn unfenced(table: &'a DynamoTable) -> Self {
        Self {
            table,
            stage: format!("history-stage#{}", Uuid::new_v4()),
            actions: Vec::new(),
            reservations: Vec::new(),
            payloads: Vec::new(),
        }
    }

    pub(super) fn add(&mut self, action: TransactWriteItem) {
        self.actions.push(action);
    }

    pub(super) fn save<T: Serialize>(
        &mut self,
        pk: &str,
        sk: &str,
        old: Option<&Item>,
        payload: &T,
    ) -> Result<()> {
        let row = self.payload_row(key(pk, sk), payload)?;
        let put = Put::builder()
            .table_name(&self.table.name)
            .set_item(Some(row));
        let put = match revision(old)? {
            Some(revision) => put
                .condition_expression("revision = :expected")
                .expression_attribute_values(":expected", string(revision)),
            None => put.condition_expression(ABSENT),
        };
        self.actions.push(
            TransactWriteItem::builder()
                .put(put.build().map_err(build_error)?)
                .build(),
        );
        Ok(())
    }

    pub(super) fn stage(&self) -> &str {
        &self.stage
    }

    pub(super) fn has_reservations(&self) -> bool {
        !self.reservations.is_empty()
    }

    pub(super) fn reserve(&mut self, writes: [TransactWriteItem; 3]) {
        self.reservations.push(writes);
    }

    pub(super) fn payload_row<T: Serialize>(&mut self, mut row: Item, payload: &T) -> Result<Item> {
        row.insert(REVISION.into(), string(&self.stage));
        row.insert("payload".into(), binary(self.reference(encode(payload)?)?));
        Ok(row)
    }

    /// Preserve inline binary data for ordinary config and domain rows. The
    /// caller supplies the keyed row and its metadata before adding the data.
    pub(super) fn save_row_data(&mut self, row: &mut Item, bytes: Vec<u8>) -> Result<()> {
        let mut used = ROW_OVERHEAD_BYTES;
        for (name, value) in row.iter() {
            used += name.len()
                + match value {
                    AttributeValue::S(value) => value.len(),
                    AttributeValue::N(_) => 21,
                    AttributeValue::Bool(_) => 1,
                    _ => return Err(Error::Internal("unexpected payload row metadata".into())),
                };
        }
        if bytes.len() <= ROW_BYTES.saturating_sub(used + "data".len()) {
            row.insert("data".into(), binary(bytes));
        } else {
            let reference = self.reference(bytes)?;
            if reference.len() > ROW_BYTES.saturating_sub(used + "payload".len()) {
                return Err(Error::TransactionSizeLimit(
                    "DynamoDB payload row metadata exceeds the item limit".into(),
                ));
            }
            row.insert("payload".into(), binary(reference));
        }
        Ok(())
    }

    fn reference(&mut self, bytes: Vec<u8>) -> Result<Vec<u8>> {
        if bytes.len() > MAX_PAYLOAD_BYTES {
            return Err(Error::TransactionSizeLimit(format!(
                "encoded payload is {} bytes, limit is {MAX_PAYLOAD_BYTES}",
                bytes.len()
            )));
        }
        let reference = PayloadRef {
            stage: self.stage.clone(),
            slot: self.payloads.len(),
            bytes: bytes.len(),
            checksum: openssl::sha::sha256(&bytes),
        };
        self.payloads.push(bytes);
        encode(&reference)
    }

    pub(super) fn check(&mut self, pk: &str, sk: &str, old: Option<&Item>) -> Result<()> {
        let check = ConditionCheck::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(pk, sk)));
        let check = match revision(old)? {
            Some(revision) => check
                .condition_expression("revision = :expected")
                .expression_attribute_values(":expected", string(revision)),
            None => check.condition_expression(ABSENT),
        };
        self.actions.push(
            TransactWriteItem::builder()
                .condition_check(check.build().map_err(build_error)?)
                .build(),
        );
        Ok(())
    }

    /// False means an optimistic precondition lost the race and nothing was
    /// published. Transport failures may leave the outcome unknown.
    pub(super) async fn commit(mut self, receipt: Item) -> Result<bool> {
        self.add(self.table.insert(receipt).map_err(error)?);
        self.publish().await
    }

    pub(super) async fn publish(self) -> Result<bool> {
        match self.publish_transaction().await? {
            Ok(()) => Ok(true),
            Err(DynamoError::Canceled(_)) => Ok(false),
            Err(err) => Err(error(err)),
        }
    }

    /// Keep staging errors separate from the row transaction, whose original
    /// action indexes identify the failed row conditions.
    pub(super) async fn publish_rows(self) -> Result<super::Result<()>> {
        if self.payloads.is_empty() && !self.has_reservations() {
            return Ok(self.table.transact(self.actions).await);
        }
        self.publish_transaction().await
    }

    async fn publish_transaction(mut self) -> Result<super::Result<()>> {
        let mut guard = key(&self.stage, GUARD);
        guard.insert("phase".into(), string(STAGING));
        guard.insert("opened".into(), number(staging::now()));
        guard.insert("lease_until".into(), staging::lease());
        self.table
            .transact(vec![self.table.insert(guard).map_err(error)?])
            .await
            .map_err(error)?;
        let has_reservations = self.has_reservations();
        if let Err(err) = self.stage_data().await {
            if has_reservations {
                let _ = abandon(self.table, &self.stage).await;
                if matches!(err, DynamoError::Canceled(_)) {
                    // The indexed write can retry a lost reservation.
                    return Ok(Err(err));
                }
            }
            return Err(error(err));
        }

        self.actions
            .push(phase_change(self.table, &self.stage, COMMITTED)?);
        let result = self.table.transact(self.actions).await;
        if matches!(result, Err(DynamoError::Canceled(_))) {
            // Commit definitively failed. Mark the stage first, then clean
            // it independently. An interrupted cleanup is safe to resume.
            let _ = abandon(self.table, &self.stage).await;
        }
        Ok(result)
    }

    async fn stage_data(&mut self) -> super::Result<()> {
        // A reservation group must stay in the same transaction as its
        // completion check. These rows contain keys, checksums and references.
        let mut reservations = std::mem::take(&mut self.reservations)
            .into_iter()
            .peekable();
        while reservations.peek().is_some() {
            let mut writes = vec![STAGE_GUARD.renew(self.table, &self.stage, GUARD)?];
            writes.extend(reservations.by_ref().take(32).flatten());
            self.table.transact(writes).await?;
        }

        let mut writes = Vec::new();
        for (slot, payload) in self.payloads.iter().enumerate() {
            for (part, bytes) in payload.chunks(CHUNK_BYTES).enumerate() {
                let mut item = key(&self.stage, &chunk_key(slot, part));
                item.insert("data".into(), binary(bytes.to_vec()));
                writes.push(self.table.insert(item)?);
                if writes.len() == CHUNKS_PER_WRITE {
                    writes.push(STAGE_GUARD.renew(self.table, &self.stage, GUARD)?);
                    self.table.transact(std::mem::take(&mut writes)).await?;
                }
            }
        }
        if !writes.is_empty() {
            writes.push(STAGE_GUARD.renew(self.table, &self.stage, GUARD)?);
            self.table.transact(writes).await?;
        }
        Ok(())
    }
}

fn revision(item: Option<&Item>) -> Result<Option<&str>> {
    item.map(|row| get_str(row, REVISION).map_err(error))
        .transpose()
}

fn phase_change(table: &DynamoTable, stage: &str, phase: &str) -> Result<TransactWriteItem> {
    let update = Update::builder()
        .table_name(&table.name)
        .set_key(Some(key(stage, GUARD)))
        .condition_expression("phase = :staging")
        .update_expression("SET phase = :next")
        .expression_attribute_values(":staging", string(STAGING))
        .expression_attribute_values(":next", string(phase))
        .build()
        .map_err(build_error)?;
    Ok(TransactWriteItem::builder().update(update).build())
}

async fn abandon(table: &DynamoTable, stage: &str) -> Result<()> {
    match table
        .transact(vec![phase_change(table, stage, ABANDONED)?])
        .await
    {
        Ok(()) => {}
        Err(DynamoError::Canceled(_)) => {
            let Some(guard) = table.get(stage, GUARD).await.map_err(error)? else {
                return Ok(());
            };
            if get_str(&guard, "phase").map_err(error)? != ABANDONED {
                return Ok(());
            }
        }
        Err(err) => return Err(error(err)),
    }
    while clean_chunk_page(table, stage).await? {}
    Ok(())
}

async fn clean_chunk_page(table: &DynamoTable, stage: &str) -> Result<bool> {
    let page = table
        .query(stage)
        .key_condition_expression("pk = :pk AND begins_with(sk, :chunk)")
        .expression_attribute_values(":chunk", string("chunk#"))
        .projection_expression("sk")
        .limit(CHUNKS_PER_WRITE as i32)
        .send()
        .await
        .map_err(sdk_error)
        .map_err(error)?;
    for row in page.items() {
        delete(table, stage, get_str(row, "sk").map_err(error)?).await?;
    }
    let more = page.last_evaluated_key().is_some_and(|key| !key.is_empty());
    if !more {
        delete(table, stage, GUARD).await?;
    }
    Ok(more)
}

pub(super) async fn delete(table: &DynamoTable, pk: &str, sk: &str) -> Result<()> {
    table
        .client
        .delete_item()
        .table_name(&table.name)
        .set_key(Some(key(pk, sk)))
        .send()
        .await
        .map_err(sdk_error)
        .map_err(error)?;
    Ok(())
}

/// Find a bounded page of candidate guards, then check each lease atomically.
pub(super) async fn reap_page(
    table: &DynamoTable,
    start: Option<Item>,
    cutoffs: Cutoffs,
) -> Result<Option<Item>> {
    let page = table
        .client
        .scan()
        .table_name(&table.name)
        .filter_expression(format!(
            "begins_with(pk, :prefix) AND sk = :guard AND {RECOVERABLE}"
        ))
        .expression_attribute_names("#phase", "phase")
        .expression_attribute_names("#opened", STAGE_GUARD.opened)
        .expression_attribute_values(":prefix", string("history-stage#"))
        .expression_attribute_values(":guard", string(GUARD))
        .expression_attribute_values(":abandoned", string(ABANDONED))
        .expression_attribute_values(":pending", string(STAGING))
        .expression_attribute_values(":now", number(cutoffs.lease))
        .expression_attribute_values(":legacy", number(cutoffs.legacy))
        .projection_expression("pk")
        .limit(PAGE_SIZE)
        .set_exclusive_start_key(start)
        .send()
        .await
        .map_err(sdk_error)
        .map_err(error)?;
    for row in page.items() {
        let stage = get_str(row, "pk").map_err(error)?;
        if let Err(error) = reap_stage(table, stage, cutoffs).await {
            eprintln!("DynamoDB History staging recovery for {stage}: {error}");
        }
    }
    Ok(page.last_evaluated_key.filter(|item| !item.is_empty()))
}

pub(super) async fn reap_stage(table: &DynamoTable, stage: &str, cutoffs: Cutoffs) -> Result<()> {
    if STAGE_GUARD
        .claim(table, stage, GUARD, cutoffs)
        .await
        .map_err(error)?
    {
        clean_chunk_page(table, stage).await?;
    }
    Ok(())
}

fn chunk_key(slot: usize, part: usize) -> String {
    format!("chunk#{slot:04x}#{part:04x}")
}

pub(super) async fn load_row_data(table: &DynamoTable, mut row: Item) -> super::Result<Vec<u8>> {
    if row.contains_key("data") {
        return take_bytes(&mut row, "data");
    }
    load_bytes(table, row).await
}

pub(super) async fn load<T: DeserializeOwned>(table: &DynamoTable, row: Item) -> Result<T> {
    decode(&load_bytes(table, row).await.map_err(error)?)
}

async fn load_bytes(table: &DynamoTable, mut row: Item) -> super::Result<Vec<u8>> {
    let reference: PayloadRef = serde_json::from_slice(&take_bytes(&mut row, "payload")?)
        .map_err(|err| DynamoError::Data(err.to_string()))?;
    if reference.bytes == 0 || reference.bytes > MAX_PAYLOAD_BYTES {
        return Err(DynamoError::Data("invalid staged payload length".into()));
    }
    let mut bytes = Vec::with_capacity(reference.bytes);
    for part in 0..reference.bytes.div_ceil(CHUNK_BYTES) {
        let mut row = table
            .get(&reference.stage, &chunk_key(reference.slot, part))
            .await?
            .ok_or_else(|| DynamoError::Data("missing staged payload chunk".into()))?;
        bytes.extend(take_bytes(&mut row, "data")?);
    }
    if bytes.len() != reference.bytes || openssl::sha::sha256(&bytes) != reference.checksum {
        return Err(DynamoError::Data("staged payload checksum mismatch".into()));
    }
    Ok(bytes)
}

pub(super) async fn shard_range(table: &DynamoTable, shard_id: i32) -> Result<i64> {
    let shard = shards::shard_key(shard_id);
    let current = table
        .get(
            get_str(&shard, "pk").map_err(error)?,
            get_str(&shard, "sk").map_err(error)?,
        )
        .await
        .map_err(error)?
        .ok_or_else(|| Error::EntityNotExists(format!("shard {shard_id} does not exist")))?;
    get_i64(&current, shards::RANGE).map_err(error)
}

pub(super) async fn check_shard(table: &DynamoTable, shard_id: i32, range_id: i64) -> Result<()> {
    let actual_range_id = shard_range(table, shard_id).await?;
    if actual_range_id != range_id {
        return Err(Error::ShardOwnershipLost {
            shard_id,
            expected_range_id: range_id,
            actual_range_id,
        });
    }
    Ok(())
}

pub(super) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|err| Error::Internal(err.to_string()))
}

pub(super) fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    serde_json::from_slice(data).map_err(|err| Error::InternalDataInconsistency(err.to_string()))
}

pub(super) fn digest(bytes: &[u8]) -> String {
    openssl::sha::sha256(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn build_error(err: aws_sdk_dynamodb::error::BuildError) -> Error {
    error(err.into())
}

pub(super) fn error(err: DynamoError) -> Error {
    match err {
        DynamoError::Data(_) => Error::InternalDataInconsistency(err.to_string()),
        DynamoError::Timeout(_) => Error::Timeout(err.to_string()),
        DynamoError::Unavailable(_) => Error::DbUnavailable(err.to_string()),
        DynamoError::Busy(_) => Error::ServiceBusy(err.to_string()),
        DynamoError::Canceled(_) => Error::ConditionFailed(err.to_string()),
        DynamoError::Request(_) => Error::Internal(err.to_string()),
    }
}
