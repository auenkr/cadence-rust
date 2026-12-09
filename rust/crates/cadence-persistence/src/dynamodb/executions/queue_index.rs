//! Ordered History task index. A reservation owns a task key until its
//! publication commits or is abandoned. The publication guard is also the
//! visibility boundary for workflow state and every task in a large batch.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use aws_sdk_dynamodb::types::{ConditionCheck, Delete, Put, TransactWriteItem};

use crate::history_contract::{HistoryTaskCategory, PersistenceError};
use crate::history_task_sql::{HistoryTaskPage, HistoryTaskQuery};

use super::super::publish::{
    build_error, decode, digest, encode, error, load, reap_stage, Publication, Result, COMMITTED,
    GUARD, REVISION, STAGING,
};
use super::super::staging::{Cutoffs, ABANDONED};
use super::super::{
    get_i64, get_str, key, ordered_i64, sdk_error, string, DynamoError, Item, ABSENT,
};
use super::{
    completion_partition, task_conflict, task_key, task_partition, task_position,
    DynamoExecutionStore, TaskBatch, TaskPosition,
};

const INDEX_READY: &str = "ordered-index-v1";
const LEGACY_REVISION: &str = "task-revision";
const COMPLETION_BATCH: usize = 50;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Staging,
    Committed,
    Abandoned,
}

impl DynamoExecutionStore {
    pub(super) async fn plan_indexed_tasks(
        &self,
        publication: &mut Publication<'_>,
        shard: i32,
        tasks: &TaskBatch,
    ) -> Result<()> {
        self.ensure_queue_index(shard).await?;
        self.reserve_tasks(publication, shard, tasks).await
    }

    async fn reserve_tasks(
        &self,
        publication: &mut Publication<'_>,
        shard: i32,
        tasks: &TaskBatch,
    ) -> Result<()> {
        for (category, tasks) in &tasks.0 {
            let owners = queue_partition("history-task-owner", shard, category);
            let pending = pending_partition(shard, category);
            let completed = completion_partition(shard, category);
            for task in tasks {
                let position = task_position(category, task);
                let sk = ordered_position(position);
                let fingerprint = digest(&encode(task)?);
                let old = self.row(&owners, &sk).await?;
                let mut previous = None;
                if let Some(old) = &old {
                    let owner = stage_id(old)?;
                    previous = Some(owner);
                    match self.wait_for_queue_owner(owner).await? {
                        Stage::Committed => {
                            if get_str(old, "hash").map_err(error)? != fingerprint {
                                return Err(task_conflict(position));
                            }
                            continue;
                        }
                        Stage::Staging => {
                            return Err(PersistenceError::ServiceBusy(
                                "History task key is being published".into(),
                            ));
                        }
                        Stage::Abandoned => {}
                    }
                }

                let ack_key = task_key(position);
                let acked = self.row(&completed, &ack_key).await?.is_some();
                let check_ack = ConditionCheck::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(&completed, &ack_key)))
                    .condition_expression(if acked {
                        "attribute_exists(pk)"
                    } else {
                        ABSENT
                    })
                    .build()
                    .map_err(build_error)?;
                let mut owner = key(&owners, &sk);
                owner.insert(REVISION.into(), string(publication.stage()));
                owner.insert("hash".into(), string(fingerprint));
                let put_owner = Put::builder()
                    .table_name(&self.table.name)
                    .set_item(Some(owner));
                let put_owner = match previous {
                    Some(revision) => put_owner
                        .condition_expression("revision = :previous")
                        .expression_attribute_values(":previous", string(revision)),
                    None => put_owner.condition_expression(ABSENT),
                };
                let pending_key = key(&pending, &sk);
                let pending_write = if acked {
                    self.delete_pending(pending_key)?
                } else {
                    let row = publication.payload_row(pending_key, task)?;
                    let put = Put::builder()
                        .table_name(&self.table.name)
                        .set_item(Some(row))
                        .build()
                        .map_err(build_error)?;
                    TransactWriteItem::builder().put(put).build()
                };
                publication.reserve([
                    TransactWriteItem::builder()
                        .condition_check(check_ack)
                        .build(),
                    TransactWriteItem::builder()
                        .put(put_owner.build().map_err(build_error)?)
                        .build(),
                    pending_write,
                ]);
            }
        }
        Ok(())
    }

    async fn queue_stage(&self, stage: &str) -> Result<Stage> {
        phase(self.row(stage, GUARD).await?.as_ref())
    }

    async fn recover_queue_stage(&self, stage: &str) -> Result<Stage> {
        let row = self.row(stage, GUARD).await?;
        let state = phase(row.as_ref())?;
        if let (Stage::Staging, Some(guard)) = (state, row) {
            let cutoffs = Cutoffs::current();
            let (field, cutoff) = if guard.contains_key("lease_until") {
                ("lease_until", cutoffs.lease)
            } else {
                ("opened", cutoffs.legacy)
            };
            if get_i64(&guard, field).map_err(error)? < cutoff {
                // Recovery rechecks the lease and phase against a racing writer.
                reap_stage(&self.table, stage, cutoffs).await?;
                return self.queue_stage(stage).await;
            }
        }
        Ok(state)
    }

    async fn wait_for_queue_owner(&self, stage: &str) -> Result<Stage> {
        let mut state = self.recover_queue_stage(stage).await?;
        // A racing retry can observe reservations before the original
        // operation installs its receipt. Give that publication time to
        // resolve before returning a retryable error.
        for delay_ms in [20, 40, 80, 160, 320, 640] {
            if state != Stage::Staging {
                break;
            }
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            state = self.queue_stage(stage).await?;
        }
        Ok(state)
    }

    // Activate after draining pre-index History writers. Retained batches are
    // immutable, so an interrupted import can replay without reviving a task.
    async fn ensure_queue_index(&self, shard: i32) -> Result<()> {
        let legacy = task_partition(shard);
        let writes = format!("history-write#{shard}");
        if self.row(&writes, INDEX_READY).await?.is_some() {
            return Ok(());
        }
        let revision = self.row(&writes, LEGACY_REVISION).await?;
        let mut cursor = None;
        loop {
            let page = self
                .table
                .query(&legacy)
                .set_exclusive_start_key(cursor)
                .limit(16)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for row in page.items.unwrap_or_default() {
                let tasks: TaskBatch = load(&self.table, row).await?;
                let mut publication = Publication::unfenced(&self.table);
                self.reserve_tasks(&mut publication, shard, &tasks).await?;
                if publication.has_reservations() && !publication.publish().await? {
                    return Err(index_busy());
                }
            }
            cursor = page.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        let mut publication = Publication::unfenced(&self.table);
        publication.check(&writes, LEGACY_REVISION, revision.as_ref())?;
        if publication.commit(key(&writes, INDEX_READY)).await?
            || self.row(&writes, INDEX_READY).await?.is_some()
        {
            return Ok(());
        }
        Err(index_busy())
    }

    pub async fn get_history_task_page(
        &self,
        request: HistoryTaskQuery,
    ) -> Result<HistoryTaskPage> {
        let page_size = usize::try_from(request.page_size)
            .ok()
            .filter(|&size| size > 0)
            .ok_or_else(|| {
                PersistenceError::InvalidArgument("task page size must be positive".into())
            })?;
        let cursor: Option<TaskPosition> = if request.next_page_token.is_empty() {
            None
        } else {
            Some(
                decode(&request.next_page_token)
                    .map_err(|err| PersistenceError::InvalidArgument(err.to_string()))?,
            )
        };
        let Some((first, last)) = bounds(&request) else {
            return Ok(HistoryTaskPage::default());
        };
        if cursor.is_some_and(|cursor| cursor >= last) {
            return Ok(HistoryTaskPage::default());
        }
        self.ensure_queue_index(request.shard_id).await?;
        let pk = pending_partition(request.shard_id, &request.category);
        let mut start = cursor
            .filter(|&cursor| cursor >= first)
            .map(|cursor| key(&pk, &ordered_position(cursor)));
        let first = string(ordered_position(first));
        let last = string(ordered_position(last));
        let mut tasks = Vec::new();
        let mut last_position = None;
        let mut stages = BTreeMap::new();
        loop {
            let page = self
                .table
                .query(&pk)
                .key_condition_expression("pk = :pk AND sk BETWEEN :first AND :last")
                .expression_attribute_values(":first", first.clone())
                .expression_attribute_values(":last", last.clone())
                .set_exclusive_start_key(start)
                .limit((page_size + 1 - tasks.len()).min(100) as i32)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for row in page.items.unwrap_or_default() {
                let revision = stage_id(&row)?;
                let stage = match stages.get(revision) {
                    Some(stage) => *stage,
                    None => {
                        let stage = self.queue_stage(revision).await?;
                        stages.insert(revision.to_owned(), stage);
                        stage
                    }
                };
                match stage {
                    Stage::Committed => {
                        if tasks.len() == page_size {
                            return Ok(HistoryTaskPage {
                                tasks,
                                next_page_token: encode(
                                    &last_position.expect("positive page size"),
                                )?,
                            });
                        }
                        let task = load(&self.table, row).await?;
                        last_position = Some(task_position(&request.category, &task));
                        tasks.push(task);
                    }
                    Stage::Staging => {}
                    Stage::Abandoned => self.prune_pending(&row).await?,
                }
            }
            start = page.last_evaluated_key.filter(|key| !key.is_empty());
            if start.is_none() {
                return Ok(HistoryTaskPage {
                    tasks,
                    next_page_token: Vec::new(),
                });
            }
        }
    }

    pub async fn complete_history_task(
        &self,
        shard: i32,
        category: HistoryTaskCategory,
        visibility_timestamp: i64,
        task_id: i64,
    ) -> Result<()> {
        self.complete_task_keys(shard, &category, vec![(task_id, visibility_timestamp)])
            .await
    }

    pub(super) async fn complete_task_keys(
        &self,
        shard: i32,
        category: &HistoryTaskCategory,
        keys: Vec<(i64, i64)>,
    ) -> Result<()> {
        let pending = pending_partition(shard, category);
        let completed = completion_partition(shard, category);
        let positions: Vec<_> = keys
            .into_iter()
            .map(|(id, time)| (if category.category_type == 2 { time } else { 0 }, id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        for batch in positions.chunks(COMPLETION_BATCH) {
            let mut writes = Vec::with_capacity(batch.len() * 2);
            for &position in batch {
                let ack = Put::builder()
                    .table_name(&self.table.name)
                    .set_item(Some(key(&completed, &task_key(position))))
                    .build()
                    .map_err(build_error)?;
                writes.push(TransactWriteItem::builder().put(ack).build());
                writes.push(self.delete_pending(key(&pending, &ordered_position(position)))?);
            }
            self.table.transact(writes).await.map_err(error)?;
        }
        Ok(())
    }

    fn delete_pending(&self, key: Item) -> Result<TransactWriteItem> {
        let delete = Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(key))
            .build()
            .map_err(build_error)?;
        Ok(TransactWriteItem::builder().delete(delete).build())
    }

    async fn prune_pending(&self, row: &Item) -> Result<()> {
        let keys = key(
            get_str(row, "pk").map_err(error)?,
            get_str(row, "sk").map_err(error)?,
        );
        let delete = Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(keys))
            .condition_expression("revision = :abandoned")
            .expression_attribute_values(":abandoned", string(stage_id(row)?))
            .build()
            .map_err(build_error)?;
        let write = TransactWriteItem::builder().delete(delete).build();
        match self.table.transact(vec![write]).await {
            Ok(()) | Err(DynamoError::Canceled(_)) => Ok(()),
            Err(err) => Err(error(err)),
        }
    }
}

fn phase(row: Option<&Item>) -> Result<Stage> {
    match row
        .map(|row| get_str(row, "phase"))
        .transpose()
        .map_err(error)?
    {
        Some(COMMITTED) => Ok(Stage::Committed),
        Some(STAGING) => Ok(Stage::Staging),
        Some(ABANDONED) | None => Ok(Stage::Abandoned),
        Some(phase) => Err(PersistenceError::InternalDataInconsistency(format!(
            "invalid History publication phase {phase}"
        ))),
    }
}

fn stage_id(row: &Item) -> Result<&str> {
    get_str(row, REVISION).map_err(error)
}

fn index_busy() -> PersistenceError {
    PersistenceError::ServiceBusy(
        "History task index initialization raced with a publication".into(),
    )
}

fn queue_partition(prefix: &str, shard: i32, category: &HistoryTaskCategory) -> String {
    format!(
        "{prefix}#{shard}#{}#{}",
        category.category_type, category.category_id
    )
}

fn pending_partition(shard: i32, category: &HistoryTaskCategory) -> String {
    queue_partition("history-task-pending", shard, category)
}

fn ordered_position((time, id): TaskPosition) -> String {
    format!("{:016x}#{:016x}", ordered_i64(time), ordered_i64(id))
}

fn bounds(request: &HistoryTaskQuery) -> Option<(TaskPosition, TaskPosition)> {
    let scheduled = request.category.category_type == 2;
    let (min, max) = if scheduled {
        (
            request.min_timestamp_unix_nanos,
            request.max_timestamp_unix_nanos,
        )
    } else {
        (request.min_task_id, request.max_task_id)
    };
    if min >= max {
        return None;
    }
    Some(if scheduled {
        ((min, i64::MIN), (max - 1, i64::MAX))
    } else {
        ((0, min), (0, max - 1))
    })
}
