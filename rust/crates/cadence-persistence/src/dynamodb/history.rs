mod reader;

pub use reader::DynamoHistoryReader;

use async_trait::async_trait;
use aws_sdk_dynamodb::types::{ConditionCheck, Delete, TransactWriteItem, Update};
use uuid::Uuid;

use crate::history_branch;
use crate::history_contract::{
    DataBlob, GoHistoryV2Store, HistoryBranchPage, HistoryBranchRequest, HistoryTreeBranch,
    HistoryTreeInfo, HistoryTreePage, PersistenceError as Error,
};
use crate::history_sql::{decode_history_tree_info, encode_history_tree_info};
use crate::sqlblobs::Encoding;

use super::{
    binary, get_str, key, ordered_i64, sdk_error, string, take_bytes, DynamoError, DynamoTable,
    Item, ABSENT, SIGN_BIT,
};

type Result<T> = std::result::Result<T, Error>;
const DELETE_INTENT: &str = "delete-intent";
const BRANCH_PREFIX: &str = "branch#";
const LIVE_BRANCH: &str = "attribute_exists(#data)";
const DELETE_BATCH: i32 = 99;
const WRITE_RECOVERY_BATCHES: usize = 1;
const INLINE_NODE_BYTES: usize = 380 * 1024;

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
        let branch_row = request
            .is_new_branch
            .then(|| self.encode_branch(&pk, &header, &request))
            .transpose()?;
        let header_write = match &branch_row {
            Some(row) => self.table.insert(row.clone()).map_err(history_error)?,
            None => self.check_branch(&pk, &header)?,
        };
        let fence = self.check_tree_writable(&pk)?;
        if request.data.data.len() > INLINE_NODE_BYTES {
            // The node pointer is the receipt. The branch and the pointer
            // publish only after all payload chunks are durable.
            let mut recovery_attempted = false;
            loop {
                if let Some(intent) = self.pending_delete(&pk).await? {
                    if recovery_attempted {
                        return Err(tree_busy());
                    }
                    self.recover_delete(&pk, &intent).await?;
                    recovery_attempted = true;
                }
                let mut publication = super::publish::Publication::unfenced(&self.table);
                publication.add(header_write.clone());
                publication.add(fence.clone());
                publication.save(&pk, &node, None, &request.data)?;
                let failure = match publication.publish().await {
                    Ok(true) => return Ok(()),
                    Ok(false) => None,
                    Err(error) => Some(error),
                };
                if let Some(intent) = self.pending_delete(&pk).await? {
                    if recovery_attempted {
                        return Err(tree_busy());
                    }
                    self.recover_delete(&pk, &intent).await?;
                    recovery_attempted = true;
                    continue;
                }
                let replay = self
                    .verify_node_replay(&pk, &header, &node, branch_row.as_ref(), &request.data)
                    .await;
                return match (replay, failure) {
                    (Err(_), Some(error)) => Err(error),
                    (result, _) => result,
                };
            }
        }

        let mut row = key(&pk, &node);
        row.insert("data".into(), binary(request.data.data.clone()));
        row.insert("encoding".into(), string(&request.data.encoding));
        let insert_node = self.table.insert(row).map_err(history_error)?;
        let actions = vec![header_write, insert_node, fence];
        let result = self.transact_tree_write(&pk, actions).await?;
        match result {
            Err(error) if error.canceled_at(2) => Err(tree_busy()),
            Err(error) if error.canceled_at(0) || error.canceled_at(1) => {
                self.verify_node_replay(&pk, &header, &node, branch_row.as_ref(), &request.data)
                    .await
            }
            other => other.map_err(history_error),
        }
    }

    async fn verify_node_replay(
        &self,
        pk: &str,
        header: &str,
        node: &str,
        expected_branch: Option<&Item>,
        expected_data: &DataBlob,
    ) -> Result<()> {
        let persisted = self.table.get(pk, header).await.map_err(history_error)?;
        let Some(persisted) = persisted.filter(|row| row.contains_key("data")) else {
            return Err(Error::EntityNotExists(format!(
                "history {header} does not exist"
            )));
        };
        if expected_branch.is_none_or(|expected| *expected == persisted) {
            if let Some(row) = self.table.get(pk, node).await.map_err(history_error)? {
                if self.node_data(row).await? == *expected_data {
                    return Ok(());
                }
            }
        }
        Err(Error::ConditionFailed(format!(
            "history {header} or {node} already exists with different data"
        )))
    }

    async fn node_data(&self, mut row: Item) -> Result<DataBlob> {
        if row.contains_key("payload") {
            return super::publish::load(&self.table, row).await;
        }
        Ok(DataBlob {
            data: take_bytes(&mut row, "data").map_err(history_error)?,
            encoding: get_str(&row, "encoding").map_err(history_error)?.to_owned(),
        })
    }

    /// Read node IDs in ascending order and transactions within a node in
    /// descending order. The continuation identifies the last raw item, even
    /// when a page consisted entirely of superseded transactions.
    pub async fn read_history_branch(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<HistoryBranchPage> {
        let mut page = HistoryBranchPage {
            last_node_id: request.last_node_id,
            last_transaction_id: request.last_transaction_id,
            ..Default::default()
        };
        let (rows, next_page_token) = self.node_page(&request).await?;
        for row in rows {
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
            page.nodes.push(self.node_data(row).await?);
        }
        page.next_page_token = next_page_token;
        Ok(page)
    }

    async fn node_page(&self, request: &HistoryBranchRequest) -> Result<(Vec<Item>, Vec<u8>)> {
        if request.page_size <= 0 {
            return Err(Error::InvalidArgument(
                "history page size must be positive".into(),
            ));
        }
        if request.min_node_id >= request.max_node_id {
            return Ok((Vec::new(), Vec::new()));
        }
        let pk = tree_partition(request)?;
        let branch = uuid(&request.branch_id)?;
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
        let mut token = Vec::new();
        if let Some(cursor) = output.last_evaluated_key.filter(|item| !item.is_empty()) {
            let (node_id, txn_id) = node_position(get_str(&cursor, "sk").map_err(history_error)?)?;
            token.extend_from_slice(&node_id.to_le_bytes());
            token.extend_from_slice(&txn_id.to_le_bytes());
        }
        Ok((output.items.unwrap_or_default(), token))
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
            self.check_tree_writable(&pk)?,
        ];
        let result = self.transact_tree_write(&pk, items).await?;
        match result {
            Err(error) if error.canceled_at(2) => Err(tree_busy()),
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
        self.branches_in_tree(&pk).await
    }

    async fn branches_in_tree(&self, pk: &str) -> Result<Vec<HistoryTreeBranch>> {
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let output = self
                .table
                .query(pk)
                .key_condition_expression("pk = :pk AND begins_with(sk, :branch)")
                .expression_attribute_values(":branch", string(BRANCH_PREFIX))
                .filter_expression(LIVE_BRANCH)
                .expression_attribute_names("#data", "data")
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(history_error)?;
            for row in output.items.unwrap_or_default() {
                out.push(decode_branch(row)?);
            }
            cursor = output.last_evaluated_key.filter(|item| !item.is_empty());
            if cursor.is_none() {
                return Ok(out);
            }
        }
    }

    async fn delete_branch(&self, request: HistoryBranchRequest) -> Result<()> {
        let pk = tree_partition(&request)?;
        let branch = branch_key(uuid(&request.branch_id)?);
        let Some(generation) = self.begin_delete(&pk, &branch).await? else {
            return Ok(());
        };
        self.resume_delete(&pk, &branch, &generation, usize::MAX)
            .await
    }

    async fn pending_delete(&self, pk: &str) -> Result<Option<Item>> {
        self.table
            .get(pk, DELETE_INTENT)
            .await
            .map_err(history_error)
    }

    async fn recover_delete(&self, pk: &str, intent: &Item) -> Result<()> {
        let branch = get_str(intent, "branch").map_err(history_error)?;
        let generation = get_str(intent, "generation").map_err(history_error)?;
        self.resume_delete(pk, branch, generation, WRITE_RECOVERY_BATCHES)
            .await
    }

    async fn resume_delete(
        &self,
        pk: &str,
        branch: &str,
        generation: &str,
        mut batches_left: usize,
    ) -> Result<()> {
        // The exclusive intent keeps the branch catalog stable until the
        // tombstone commits. Restarting recomputes the same physical cutoffs.
        let branch_id = branch.strip_prefix(BRANCH_PREFIX).ok_or_else(|| {
            Error::InternalDataInconsistency("invalid history delete intent branch key".into())
        })?;
        let branches = self.branches_in_tree(pk).await?;
        let Some(target) = branches.iter().find(|row| row.branch_id == branch_id) else {
            // A concurrent retry completed this same deletion.
            return Ok(());
        };
        let request = HistoryBranchRequest {
            branch_id: target.branch_id.clone(),
            ancestors: target.ancestors.clone(),
            ..Default::default()
        };
        let referred = history_branch::max_referred_node_ids(&branches);
        for range in history_branch::deletion_ranges(&request) {
            if range.branch_id != request.branch_id
                && branches.iter().any(|row| row.branch_id == range.branch_id)
            {
                // Cassandra leaves a live ancestor for its own deletion.
                break;
            }
            let shared = referred
                .get(&range.branch_id)
                .filter(|_| branches.len() > 1);
            let min = shared.copied().unwrap_or(range.begin_node_id);
            if !self
                .delete_nodes(
                    pk,
                    generation,
                    uuid(&range.branch_id)?,
                    min,
                    &mut batches_left,
                )
                .await?
            {
                return Ok(());
            }
            if shared.is_some() {
                break;
            }
        }

        let tombstone = Update::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(pk, branch)))
            .update_expression("REMOVE #data, encoding")
            .expression_attribute_names("#data", "data")
            .build()
            .map_err(DynamoError::from)
            .map_err(history_error)?;
        let release = self
            .delete_item(pk, DELETE_INTENT)
            .condition_expression("generation = :generation")
            .expression_attribute_values(":generation", string(generation))
            .build()
            .map_err(DynamoError::from)
            .map_err(history_error)?;
        match self
            .table
            .transact(vec![
                TransactWriteItem::builder().delete(release).build(),
                TransactWriteItem::builder().update(tombstone).build(),
            ])
            .await
        {
            // A late retry must never delete a subsequent intent.
            Err(error) if error.canceled_at(0) => Ok(()),
            result => result.map_err(history_error),
        }
    }

    async fn begin_delete(&self, pk: &str, branch: &str) -> Result<Option<String>> {
        for _ in 0..4 {
            if let Some(intent) = self.pending_delete(pk).await? {
                let owner = get_str(&intent, "branch").map_err(history_error)?;
                if owner == branch {
                    let generation = get_str(&intent, "generation").map_err(history_error)?;
                    return Ok(Some(generation.to_owned()));
                }
                return Err(tree_busy());
            }
            let generation = Uuid::new_v4().to_string();
            let mut intent = key(pk, DELETE_INTENT);
            intent.insert("branch".into(), string(branch));
            intent.insert("generation".into(), string(&generation));
            let acquire = self.table.insert(intent).map_err(history_error)?;
            match self
                .table
                .transact(vec![self.check_branch(pk, branch)?, acquire])
                .await
            {
                Ok(()) => return Ok(Some(generation)),
                Err(error) if error.canceled_at(0) => return Ok(None),
                Err(error) if error.canceled_at(1) => continue,
                Err(error) => return Err(history_error(error)),
            }
        }
        Err(tree_busy())
    }

    async fn delete_nodes(
        &self,
        pk: &str,
        generation: &str,
        branch: Uuid,
        min: i64,
        batches_left: &mut usize,
    ) -> Result<bool> {
        loop {
            let page = self
                .table
                .query(pk)
                .key_condition_expression("pk = :pk AND sk BETWEEN :lower AND :upper")
                .expression_attribute_values(":lower", string(node_key(branch, min, i64::MAX)))
                .expression_attribute_values(":upper", string(node_key(branch, i64::MAX, i64::MIN)))
                .projection_expression("sk")
                .limit(DELETE_BATCH)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(history_error)?;
            if page.items().is_empty() {
                return Ok(true);
            }
            // Leave the durable fence in place when the write's cleanup budget
            // is exhausted. The next attempt starts with the remaining rows.
            *batches_left = batches_left.checked_sub(1).ok_or_else(tree_busy)?;
            let fence = ConditionCheck::builder()
                .table_name(&self.table.name)
                .set_key(Some(key(pk, DELETE_INTENT)))
                .condition_expression("generation = :generation")
                .expression_attribute_values(":generation", string(generation))
                .build()
                .map_err(DynamoError::from)
                .map_err(history_error)?;
            let mut actions = vec![TransactWriteItem::builder().condition_check(fence).build()];
            for row in page.items() {
                let sk = get_str(row, "sk").map_err(history_error)?;
                let delete = self
                    .delete_item(pk, sk)
                    .build()
                    .map_err(DynamoError::from)
                    .map_err(history_error)?;
                actions.push(TransactWriteItem::builder().delete(delete).build());
            }
            match self.table.transact(actions).await {
                Ok(()) => {}
                Err(error) if error.canceled_at(0) => return Ok(false),
                Err(error) => return Err(history_error(error)),
            }
        }
    }

    fn delete_item(&self, pk: &str, sk: &str) -> aws_sdk_dynamodb::types::builders::DeleteBuilder {
        Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(pk, sk)))
    }

    async fn transact_tree_write(
        &self,
        pk: &str,
        actions: Vec<TransactWriteItem>,
    ) -> Result<super::Result<()>> {
        // The tree fence is the final action. Keep it on the retry so a new
        // deletion or a helper finishing concurrently cannot let writes slip in.
        let fence_index = actions.len() - 1;
        let result = self.table.transact(actions.clone()).await;
        if matches!(&result, Err(error) if error.canceled_at(fence_index)) {
            if let Some(intent) = self.pending_delete(pk).await? {
                self.recover_delete(pk, &intent).await?;
            }
            return Ok(self.table.transact(actions).await);
        }
        Ok(result)
    }

    fn check_tree_writable(&self, pk: &str) -> Result<TransactWriteItem> {
        let condition = ConditionCheck::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(pk, DELETE_INTENT)))
            .condition_expression(ABSENT)
            .build()
            .map_err(DynamoError::from)
            .map_err(history_error)?;
        Ok(TransactWriteItem::builder()
            .condition_check(condition)
            .build())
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
            .condition_expression(LIVE_BRANCH)
            .expression_attribute_names("#data", "data")
            .build()
            .map_err(DynamoError::from)
            .map_err(history_error)?;
        Ok(TransactWriteItem::builder()
            .condition_check(condition)
            .build())
    }
}

#[async_trait]
impl GoHistoryV2Store for DynamoHistoryEvents {
    async fn append_history_nodes(&self, request: HistoryBranchRequest) -> Result<()> {
        Self::append_history_nodes(self, request).await
    }

    async fn read_history_branch(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<HistoryBranchPage> {
        Self::read_history_branch(self, request).await
    }

    async fn fork_history_branch(
        &self,
        request: HistoryBranchRequest,
        fork_node_id: i64,
        new_branch_id: String,
    ) -> Result<HistoryBranchRequest> {
        Self::fork_history_branch(self, request, fork_node_id, new_branch_id).await
    }

    async fn delete_history_branch(&self, request: HistoryBranchRequest) -> Result<()> {
        self.delete_branch(request).await
    }

    async fn get_history_tree(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<Vec<HistoryTreeBranch>> {
        Self::get_history_tree(self, request).await
    }

    async fn get_all_history_tree_branches(
        &self,
        _shard_id: i32,
        page_size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<HistoryTreePage> {
        if page_size <= 0 {
            return Err(Error::InvalidArgument(
                "history page size must be positive".into(),
            ));
        }
        let mut cursor = if next_page_token.is_empty() {
            None
        } else {
            let (pk, sk): (String, String) = serde_json::from_slice(&next_page_token)
                .map_err(|_| Error::InvalidArgument("invalid history tree page token".into()))?;
            Some(key(&pk, &sk))
        };
        let mut page = HistoryTreePage::default();
        while page.branches.len() < page_size as usize {
            let output = self
                .table
                .client
                .scan()
                .table_name(&self.table.name)
                .consistent_read(true)
                .filter_expression("begins_with(pk, :history) AND begins_with(sk, :branch) AND attribute_exists(#data)")
                .expression_attribute_values(":history", string("history#"))
                .expression_attribute_values(":branch", string(BRANCH_PREFIX))
                .expression_attribute_names("#data", "data")
                .set_exclusive_start_key(cursor)
                .limit(page_size - page.branches.len() as i32)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(history_error)?;
            for row in output.items.unwrap_or_default() {
                page.branches.push(decode_branch(row)?);
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                return Ok(page);
            }
        }
        if let Some(cursor) = cursor {
            let pk = get_str(&cursor, "pk").map_err(history_error)?;
            let sk = get_str(&cursor, "sk").map_err(history_error)?;
            page.next_page_token = serde_json::to_vec(&(pk, sk))
                .map_err(|error| Error::Internal(error.to_string()))?;
        }
        Ok(page)
    }
}

fn decode_branch(mut row: Item) -> Result<HistoryTreeBranch> {
    let invalid = || Error::InternalDataInconsistency("invalid history branch key".into());
    let pk = get_str(&row, "pk").map_err(history_error)?;
    let (shard_id, tree_id) = pk
        .strip_prefix("history#")
        .and_then(|value| value.split_once('#'))
        .ok_or_else(invalid)?;
    let shard_id = shard_id.parse().map_err(|_| invalid())?;
    let tree_id = tree_id.to_owned();
    let branch_id = get_str(&row, "sk")
        .map_err(history_error)?
        .strip_prefix(BRANCH_PREFIX)
        .ok_or_else(invalid)?
        .to_owned();
    let data = take_bytes(&mut row, "data").map_err(history_error)?;
    let encoding = get_str(&row, "encoding").map_err(history_error)?;
    let info = decode_history_tree_info(&data, encoding)
        .map_err(|error| Error::InternalDataInconsistency(error.to_string()))?;
    Ok(HistoryTreeBranch {
        shard_id,
        tree_id,
        branch_id,
        fork_time_unix_nanos: info.created_time_unix_nanos,
        info: info.info,
        ancestors: info.ancestors,
    })
}

fn tree_busy() -> Error {
    Error::ServiceBusy("history tree has a pending branch deletion".into())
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
    format!("{BRANCH_PREFIX}{branch}")
}

fn node_key(branch: Uuid, node_id: i64, txn_id: i64) -> String {
    // Complement the transaction to reverse its order within one node.
    format!(
        "node#{branch}#{:016x}#{:016x}",
        ordered_i64(node_id),
        ordered_i64(!txn_id)
    )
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
