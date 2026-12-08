use aws_sdk_dynamodb::types::{ConditionCheck, TransactWriteItem};
use uuid::Uuid;

use crate::history_branch;
use crate::history_contract::{
    DataBlob, HistoryBranchPage, HistoryBranchRequest, HistoryTreeBranch, HistoryTreeInfo,
    PersistenceError as Error,
};
use crate::history_sql::{decode_history_tree_info, encode_history_tree_info};
use crate::sqlblobs::Encoding;

use super::{binary, get_str, key, sdk_error, string, take_bytes, DynamoError, DynamoTable, Item};

type Result<T> = std::result::Result<T, Error>;

/// Durable History event nodes and branch metadata. Node payloads are opaque
/// Cadence blobs; branch records use the existing Cadence tree-info codec.
#[derive(Clone, Debug)]
pub struct DynamoHistoryEvents {
    table: DynamoTable,
    encoding: Encoding,
}

impl DynamoHistoryEvents {
    pub fn new(table: DynamoTable, encoding: Encoding) -> Self {
        Self { table, encoding }
    }

    /// Publish a new branch and its first node in one transaction. A retry of
    /// the same node ID and transaction ID succeeds only for identical bytes.
    pub async fn append_history_nodes(&self, request: HistoryBranchRequest) -> Result<()> {
        let begin = request
            .ancestors
            .last()
            .map_or(1, |range| range.end_node_id);
        if request.node_id < begin {
            return Err(Error::InvalidPersistenceRequest(
                "cannot append to ancestors' nodes".into(),
            ));
        }
        let pk = tree_partition(&request)?;
        let branch = uuid(&request.branch_id)?;
        let header = branch_key(branch);
        let node = node_key(branch, request.node_id, request.transaction_id);
        let mut row = key(&pk, &node);
        row.insert("data".into(), binary(request.data.data.clone()));
        row.insert("encoding".into(), string(&request.data.encoding));
        let branch_row = request
            .is_new_branch
            .then(|| self.encode_branch(&pk, &header, &request))
            .transpose()?;
        let header_write = match &branch_row {
            Some(row) => self.table.insert(row.clone()).map_err(history_error)?,
            None => self.check_branch(&pk, &header)?,
        };
        let insert_node = self.table.insert(row.clone()).map_err(history_error)?;
        match self.table.transact(vec![header_write, insert_node]).await {
            Err(error) if error.canceled_at(0) || error.canceled_at(1) => {
                // These records are immutable. Two consistent reads suffice
                // to distinguish an identical replay from a conflicting write.
                let persisted = self.table.get(&pk, &header).await.map_err(history_error)?;
                let Some(persisted) = persisted else {
                    return Err(Error::EntityNotExists(format!(
                        "history branch {branch} does not exist"
                    )));
                };
                if branch_row
                    .as_ref()
                    .is_some_and(|expected| *expected != persisted)
                    || self
                        .table
                        .get(&pk, &node)
                        .await
                        .map_err(history_error)?
                        .as_ref()
                        != Some(&row)
                {
                    return Err(Error::ConditionFailed(format!(
                        "history branch {branch} or node {} already exists with different data",
                        request.node_id
                    )));
                }
                Ok(())
            }
            other => other.map_err(history_error),
        }
    }

    /// Read node IDs in ascending order and transactions within a node in
    /// descending order. The continuation identifies the last raw item, even
    /// when a page consisted entirely of superseded transactions.
    pub async fn read_history_branch(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<HistoryBranchPage> {
        if request.page_size <= 0 {
            return Err(Error::InvalidArgument(
                "history page size must be positive".into(),
            ));
        }
        let pk = tree_partition(&request)?;
        let branch = uuid(&request.branch_id)?;
        let mut page = HistoryBranchPage {
            last_node_id: request.last_node_id,
            last_transaction_id: request.last_transaction_id,
            ..Default::default()
        };
        if request.min_node_id >= request.max_node_id {
            return Ok(page);
        }
        let lower = node_key(branch, request.min_node_id, i64::MAX);
        let upper = node_key(branch, request.max_node_id - 1, i64::MIN);
        let start_key = if request.next_page_token.is_empty() {
            None
        } else {
            let (node_id, txn_id) = decode_cursor(&request.next_page_token)?;
            if !(request.min_node_id..request.max_node_id).contains(&node_id) {
                return Err(Error::InvalidArgument(
                    "history page token is outside the requested range".into(),
                ));
            }
            Some(key(&pk, &node_key(branch, node_id, txn_id)))
        };
        let output = self
            .table
            .query(&pk)
            .key_condition_expression("pk = :pk AND sk BETWEEN :lower AND :upper")
            .expression_attribute_values(":lower", string(lower))
            .expression_attribute_values(":upper", string(upper))
            .set_exclusive_start_key(start_key)
            .limit(request.page_size)
            .send()
            .await
            .map_err(sdk_error)
            .map_err(history_error)?;
        for mut row in output.items.unwrap_or_default() {
            let (node_id, transaction_id) =
                node_position(get_str(&row, "sk").map_err(history_error)?)?;
            if transaction_id < page.last_transaction_id {
                continue;
            }
            if node_id <= page.last_node_id {
                return Err(Error::InternalDataInconsistency(format!(
                    "history node ID {node_id} did not advance past {}",
                    page.last_node_id
                )));
            }
            page.last_node_id = node_id;
            page.last_transaction_id = transaction_id;
            page.nodes.push(DataBlob {
                data: take_bytes(&mut row, "data").map_err(history_error)?,
                encoding: get_str(&row, "encoding").map_err(history_error)?.to_owned(),
            });
        }
        if let Some(cursor) = output.last_evaluated_key.filter(|item| !item.is_empty()) {
            let (node_id, txn_id) = node_position(get_str(&cursor, "sk").map_err(history_error)?)?;
            page.next_page_token
                .extend_from_slice(&node_id.to_le_bytes());
            page.next_page_token
                .extend_from_slice(&txn_id.to_le_bytes());
        }
        Ok(page)
    }

    pub async fn fork_history_branch(
        &self,
        request: HistoryBranchRequest,
        fork_node_id: i64,
        new_branch_id: String,
    ) -> Result<HistoryBranchRequest> {
        let pk = tree_partition(&request)?;
        let source = branch_key(uuid(&request.branch_id)?);
        let new = history_branch::fork_request(&request, fork_node_id, new_branch_id);
        let target = branch_key(uuid(&new.branch_id)?);
        if target == source {
            return Err(Error::InvalidArgument(
                "a history branch cannot fork into itself".into(),
            ));
        }
        let row = self.encode_branch(&pk, &target, &new)?;
        let items = vec![
            self.check_branch(&pk, &source)?,
            self.table.insert(row.clone()).map_err(history_error)?,
        ];
        match self.table.transact(items).await {
            Err(error) if error.canceled_at(0) => Err(Error::EntityNotExists(format!(
                "source history branch {} does not exist",
                request.branch_id
            ))),
            Err(error) if error.canceled_at(1) => {
                if self.table.get(&pk, &target).await.map_err(history_error)? == Some(row) {
                    Ok(new)
                } else {
                    Err(Error::ConditionFailed(format!(
                        "history branch {} already exists",
                        new.branch_id
                    )))
                }
            }
            other => other.map(|()| new).map_err(history_error),
        }
    }

    pub async fn get_history_tree(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<Vec<HistoryTreeBranch>> {
        let pk = tree_partition(&request)?;
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let output = self
                .table
                .query(&pk)
                .key_condition_expression("pk = :pk AND begins_with(sk, :branch)")
                .expression_attribute_values(":branch", string("branch#"))
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(history_error)?;
            for mut row in output.items.unwrap_or_default() {
                let branch_id = get_str(&row, "sk")
                    .map_err(history_error)?
                    .strip_prefix("branch#")
                    .ok_or_else(|| {
                        Error::InternalDataInconsistency("invalid history branch key".into())
                    })?
                    .to_owned();
                let data = take_bytes(&mut row, "data").map_err(history_error)?;
                let encoding = get_str(&row, "encoding").map_err(history_error)?;
                let info = decode_history_tree_info(&data, encoding)
                    .map_err(|error| Error::InternalDataInconsistency(error.to_string()))?;
                out.push(HistoryTreeBranch {
                    shard_id: request.shard_id,
                    tree_id: request.tree_id.clone(),
                    branch_id,
                    fork_time_unix_nanos: info.created_time_unix_nanos,
                    info: info.info,
                    ancestors: info.ancestors,
                });
            }
            cursor = output.last_evaluated_key.filter(|item| !item.is_empty());
            if cursor.is_none() {
                return Ok(out);
            }
        }
    }

    fn encode_branch(&self, pk: &str, sk: &str, request: &HistoryBranchRequest) -> Result<Item> {
        let (data, encoding) = encode_history_tree_info(
            &HistoryTreeInfo {
                created_time_unix_nanos: request.current_timestamp_unix_nanos,
                ancestors: request.ancestors.clone(),
                info: request.info.clone(),
            },
            self.encoding,
        )
        .map_err(|error| Error::Internal(error.to_string()))?;
        let mut row = key(pk, sk);
        row.insert("data".into(), binary(data));
        row.insert("encoding".into(), string(encoding));
        Ok(row)
    }

    fn check_branch(&self, pk: &str, sk: &str) -> Result<TransactWriteItem> {
        let condition = ConditionCheck::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(pk, sk)))
            .condition_expression("attribute_exists(pk)")
            .build()
            .map_err(DynamoError::from)
            .map_err(history_error)?;
        Ok(TransactWriteItem::builder()
            .condition_check(condition)
            .build())
    }
}

fn uuid(value: &str) -> Result<Uuid> {
    Uuid::parse_str(value).map_err(|error| Error::InvalidArgument(error.to_string()))
}

fn tree_partition(request: &HistoryBranchRequest) -> Result<String> {
    Ok(format!(
        "history#{}#{}",
        request.shard_id,
        uuid(&request.tree_id)?
    ))
}

fn branch_key(branch: Uuid) -> String {
    format!("branch#{branch}")
}

// Flipping the sign bit gives signed numbers lexicographic order when padded
// to 16 hexadecimal digits. Complement the transaction to reverse that order.
const SIGN_BIT: u64 = 1 << 63;

fn node_key(branch: Uuid, node_id: i64, txn_id: i64) -> String {
    let node_order = node_id as u64 ^ SIGN_BIT;
    let txn_order = !(txn_id as u64 ^ SIGN_BIT);
    format!("node#{branch}#{node_order:016x}#{txn_order:016x}")
}

fn node_position(sk: &str) -> Result<(i64, i64)> {
    let (node, txn) = sk
        .rsplit_once('#')
        .and_then(|(prefix, txn)| prefix.rsplit_once('#').map(|(_, node)| (node, txn)))
        .ok_or_else(|| Error::InternalDataInconsistency("invalid history node key".into()))?;
    let read = |hex| {
        u64::from_str_radix(hex, 16)
            .map_err(|error| Error::InternalDataInconsistency(error.to_string()))
    };
    Ok((
        (read(node)? ^ SIGN_BIT) as i64,
        (!read(txn)? ^ SIGN_BIT) as i64,
    ))
}

fn decode_cursor(token: &[u8]) -> Result<(i64, i64)> {
    let invalid = || Error::InvalidArgument("invalid history page token".into());
    let (node, txn) = token.split_at_checked(8).ok_or_else(invalid)?;
    Ok((
        i64::from_le_bytes(node.try_into().map_err(|_| invalid())?),
        i64::from_le_bytes(txn.try_into().map_err(|_| invalid())?),
    ))
}

fn history_error(error: DynamoError) -> Error {
    let message = error.to_string();
    match error {
        DynamoError::Busy(_) => Error::ServiceBusy(message),
        DynamoError::Timeout(_) => Error::Timeout(message),
        DynamoError::Unavailable(_) => Error::DbUnavailable(message),
        DynamoError::Data(_) => Error::InternalDataInconsistency(message),
        _ => Error::Internal(message),
    }
}
