use std::collections::BTreeMap;

use crate::matching_task_store::{
    self as legacy, ListTaskListPage, TaskListKey, TaskListListItem, TaskListPageToken,
};

use super::contracts::{as_legacy, utf8};
use super::*;

const CATALOG: &str = "matching-catalog";
const CATALOG_READY: &str = "matching-catalog-v1";
const QUERY_BATCH: usize = 128;
// A full prefix plus the UUID, separator and SHA-256 occupies 1001 bytes.
const NAME_PREFIX_BYTES: usize = 452;

fn catalog_prefix(domain: Uuid, name: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut prefix = domain.simple().to_string();
    for &byte in name.iter().take(NAME_PREFIX_BYTES) {
        prefix.push(char::from(HEX[usize::from(byte >> 4)]));
        prefix.push(char::from(HEX[usize::from(byte & 15)]));
    }
    prefix
}

fn catalog_bound(domain: Uuid, name: &[u8], task_type: i32) -> String {
    let prefix = catalog_prefix(domain, name);
    if name.len() > NAME_PREFIX_BYTES {
        format!("{prefix}~")
    } else {
        // The separator sorts before a hex digit, so a name precedes its extensions.
        format!("{prefix}!{:08x}", task_type as u32 ^ (1 << 31))
    }
}

fn catalog_sk(queue: &TaskListKeyBytes) -> String {
    let bound = catalog_bound(queue.domain_id, queue.name.as_bytes(), queue.task_type);
    if bound.ends_with('~') {
        // The full queue identity is already hashed in the canonical partition key.
        format!("{bound}{}", queue_pk(queue).trim_start_matches("matching#"))
    } else {
        bound
    }
}

impl DynamoMatchingTaskStore {
    fn put_catalog(&self, queue: &TaskListKeyBytes) -> Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name(&self.table.name)
                    .set_item(Some(self.row(CATALOG, &catalog_sk(queue), queue, CATALOG)))
                    .build()
                    .map_err(DynamoError::from)?,
            )
            .build())
    }

    pub(super) fn catalog_membership(
        &self,
        queue: &TaskListKeyBytes,
        active: bool,
    ) -> Result<Option<TransactWriteItem>> {
        if std::str::from_utf8(queue.name.as_bytes()).is_err() {
            // The legacy maintenance API cannot address this queue.
            return Ok(None);
        }
        if active {
            return self.put_catalog(queue).map(Some);
        }
        Ok(Some(
            TransactWriteItem::builder()
                .delete(
                    Delete::builder()
                        .table_name(&self.table.name)
                        .set_key(Some(key(CATALOG, &catalog_sk(queue))))
                        .build()
                        .map_err(DynamoError::from)?,
                )
                .build(),
        ))
    }

    async fn ensure_catalog(&self) -> Result<()> {
        if self.table.get("system", CATALOG_READY).await?.is_some() {
            return Ok(());
        }

        // Older stores only wrote the canonical list row. Backfill once after
        // all Matching writers have been upgraded to maintain the catalog.
        // A failed backfill leaves no marker, so the next listing can resume
        // by reapplying the same membership writes.
        let mut cursor = None;
        loop {
            let page = self
                .table
                .client
                .scan()
                .table_name(&self.table.name)
                .consistent_read(true)
                .filter_expression("matching_kind = :kind AND attribute_exists(#data)")
                .expression_attribute_values(":kind", string(LIST))
                .expression_attribute_names("#data", DATA)
                .projection_expression("pk, domain_id, queue_name, task_type")
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)?;
            for mut row in page.items.unwrap_or_default() {
                let queue = decode_key(&mut row)?;
                let Some(put) = self.catalog_membership(&queue, true)? else {
                    continue;
                };
                // A concurrent delete removes membership in the same transaction
                // as the list data. Only backfill if that identity is still active.
                let active = TransactWriteItem::builder()
                    .condition_check(
                        ConditionCheck::builder()
                            .table_name(&self.table.name)
                            .set_key(Some(key(get_str(&row, "pk")?, LIST)))
                            .condition_expression("attribute_exists(#data)")
                            .expression_attribute_names("#data", DATA)
                            .build()
                            .map_err(DynamoError::from)?,
                    )
                    .build();
                match self.table.transact(vec![active, put]).await {
                    Err(error) if error.canceled_at(0) => {}
                    result => result?,
                }
            }
            cursor = page.last_evaluated_key;
            if cursor.is_none() {
                break;
            }
        }

        let marker = self.table.insert(key("system", CATALOG_READY))?;
        match self.table.transact(vec![marker]).await {
            Err(error) if error.canceled_at(0) => Ok(()),
            result => Ok(result?),
        }
    }

    pub(super) async fn catalog_page(
        &self,
        page_size: usize,
        token: Option<&TaskListPageToken>,
    ) -> legacy::Result<ListTaskListPage> {
        if page_size == 0 {
            return Err(MatchingTaskStoreError::MissingLimit);
        }
        self.ensure_catalog().await.map_err(as_legacy)?;
        let limit = page_size.saturating_add(1);
        let mut items = Vec::new();
        let mut lower = token
            .map(|token| catalog_bound(token.domain_id, token.name.as_bytes(), token.task_type));
        let mut cursor = None;
        'query: while items.len() < limit {
            let mut query = self
                .table
                .query(CATALOG)
                .limit((limit - items.len()).min(QUERY_BATCH) as i32)
                .set_exclusive_start_key(cursor);
            if let Some(lower) = &lower {
                query = query
                    .key_condition_expression("pk = :pk AND sk > :after")
                    .expression_attribute_values(":after", string(lower.as_str()));
            }
            let page = query
                .send()
                .await
                .map_err(sdk_error)
                .map_err(BytesError::from)
                .map_err(as_legacy)?;

            for row in page.items.unwrap_or_default() {
                let sk = get_str(&row, "sk")
                    .map_err(BytesError::from)
                    .map_err(as_legacy)?;
                if let Some((prefix, _)) = sk.split_once('~') {
                    items.extend(
                        self.long_name_page(prefix, token, limit - items.len())
                            .await?,
                    );
                    // Every suffix in this group is a hex digest.
                    lower = Some(format!("{prefix}~g"));
                    cursor = None;
                    continue 'query;
                }
                if let Some(item) = self.read_catalog_item(row, None).await? {
                    items.push(item);
                }
            }
            cursor = page.last_evaluated_key;
            if cursor.is_none() {
                break;
            }
        }
        let has_more = items.len() > page_size;
        items.truncate(page_size);
        let next = items
            .last()
            .filter(|_| has_more)
            .map(|item| TaskListPageToken {
                shard_id: 0,
                domain_id: item.key.domain_id,
                name: item.key.name.clone(),
                task_type: item.key.task_type,
            });
        Ok(ListTaskListPage { items, next })
    }

    // Names that exceed DynamoDB's sort key length share a prefix bucket.
    // Read only that bucket and retain its smallest requested identities.
    async fn long_name_page(
        &self,
        prefix: &str,
        token: Option<&TaskListPageToken>,
        limit: usize,
    ) -> legacy::Result<Vec<TaskListListItem>> {
        let mut cursor = None;
        let mut items = BTreeMap::new();
        loop {
            let page = self
                .table
                .query(CATALOG)
                .key_condition_expression("pk = :pk AND begins_with(sk, :prefix)")
                .expression_attribute_values(":prefix", string(format!("{prefix}~")))
                .limit(QUERY_BATCH as i32)
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(BytesError::from)
                .map_err(as_legacy)?;
            for row in page.items.unwrap_or_default() {
                if let Some(item) = self.read_catalog_item(row, token).await? {
                    items.insert((item.key.name.clone(), item.key.task_type), item);
                    if items.len() > limit {
                        items.pop_last();
                    }
                }
            }
            cursor = page.last_evaluated_key;
            if cursor.is_none() {
                return Ok(items.into_values().collect());
            }
        }
    }

    async fn read_catalog_item(
        &self,
        mut row: Item,
        token: Option<&TaskListPageToken>,
    ) -> legacy::Result<Option<TaskListListItem>> {
        let queue = decode_key(&mut row).map_err(as_legacy)?;
        let key = TaskListKey::try_from(&queue).map_err(utf8)?;
        let position = (key.domain_id, key.name.as_str(), key.task_type);
        if token.is_some_and(|token| {
            position <= (token.domain_id, token.name.as_str(), token.task_type)
        }) {
            return Ok(None);
        }
        match self.get_list(&queue_pk(&queue)).await {
            Ok(value) => Ok(Some(TaskListListItem {
                key,
                range_id: value.range_id,
                data: value.data.try_into().map_err(utf8)?,
            })),
            Err(BytesError::Legacy(MatchingTaskStoreError::NotFound)) => Ok(None),
            Err(error) => Err(as_legacy(error)),
        }
    }
}
