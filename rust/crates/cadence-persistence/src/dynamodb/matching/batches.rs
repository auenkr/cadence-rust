use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::types::{ConditionCheck, Update};

use crate::matching_blob::encode_task_bytes;
use crate::matching_native_task_store::AllocatedTaskBytes;

use super::*;

const STAGES: &str = "matching-stages";
const RECEIPTS: &str = "matching-receipts";
const PHASE: &str = "phase";
const PENDING: &str = "pending";
const COMMITTED: &str = "committed";
const ABANDONED: &str = "abandoned";
// Up to 8 * (380 KiB payload + 8 KiB name + metadata), plus guard and references.
const TASKS_PER_TRANSACTION: usize = 8;

impl DynamoMatchingTaskStore {
    pub(super) async fn append(
        &self,
        queue: &TaskListKeyBytes,
        range: i64,
        tasks: &[(Uuid, &AllocatedTaskBytes)],
    ) -> Result<()> {
        validate_key(queue)?;
        let pk = queue_pk(queue);
        match self.get_list(&pk).await {
            Ok(row) if row.range_id == range => {}
            Ok(_) | Err(BytesError::Legacy(MatchingTaskStoreError::NotFound)) => {
                return Err(fenced(queue, range));
            }
            Err(error) => return Err(error),
        }
        let mut rows = BTreeMap::new();
        for (domain, task) in tasks {
            let target = TaskListKeyBytes {
                domain_id: *domain,
                ..queue.clone()
            };
            let target_pk = queue_pk(&target);
            let sk = task_sk(task.task_id);
            let blob = checked_blob(encode_task_bytes(&task.data.for_sql()?).map_err(bad_input)?)?;
            let mut row = self.row(&target_pk, &sk, &target, "task");
            row.insert("task_id".into(), number(task.task_id));
            row.insert(DATA.into(), binary(blob));
            if rows.insert((target_pk, sk), row).is_some() {
                return Err(bad_input("duplicate task ID within Matching batch"));
            }
        }
        if rows.is_empty() {
            return self
                .commit_batch(queue, range, vec![self.range_fence(&pk, range)?])
                .await;
        }
        let mut digest_input = Vec::new();
        digest_input.extend_from_slice(b"matching-batch-v1");
        digest_input.extend_from_slice(pk.as_bytes());
        digest_input.extend_from_slice(&range.to_be_bytes());
        for ((target, sk), row) in &rows {
            digest_input.extend_from_slice(target.as_bytes());
            digest_input.extend_from_slice(sk.as_bytes());
            let blob = row
                .get(DATA)
                .and_then(|value| value.as_b().ok())
                .expect("encoded task");
            digest_input.extend_from_slice(&openssl::sha::sha256(blob.as_ref()));
        }
        let receipt = digest(&digest_input);
        if self.table.get(RECEIPTS, &receipt).await?.is_some() {
            // A replay still belongs to the original owner.
            return self
                .commit_batch(queue, range, vec![self.range_fence(&pk, range)?])
                .await;
        }
        let stage = Uuid::new_v4().to_string();
        let mut guard = key(STAGES, &stage);
        guard.insert(PHASE.into(), string(PENDING));
        guard.insert("created".into(), number(unix_seconds()));
        self.table.transact(vec![self.table.insert(guard)?]).await?;
        let result = self
            .stage_and_commit(queue, range, &pk, &stage, &receipt, rows)
            .await;
        if let Err(error) = result {
            // The phase transition serializes cleanup against a publication whose
            // response was lost. A winning publication leaves a durable receipt.
            let cleanup = self.abandon(&stage).await;
            if self.table.get(RECEIPTS, &receipt).await?.is_some() {
                return self
                    .commit_batch(queue, range, vec![self.range_fence(&pk, range)?])
                    .await;
            }
            cleanup?;
            return Err(error);
        }
        // Reference rows are only needed while an attempt can still be abandoned.
        // A later reaper can remove them if this cleanup is interrupted.
        let _ = self.clean_references(&stage, false).await;
        Ok(())
    }

    async fn stage_and_commit(
        &self,
        queue: &TaskListKeyBytes,
        range: i64,
        pk: &str,
        stage: &str,
        receipt: &str,
        rows: BTreeMap<(String, String), Item>,
    ) -> Result<()> {
        let mut rows = rows.into_iter();
        let mut chunk = 0;
        loop {
            let batch = rows
                .by_ref()
                .take(TASKS_PER_TRANSACTION)
                .collect::<Vec<_>>();
            if batch.is_empty() {
                break;
            }
            let guard = self.stage_check(stage)?;
            let mut transaction = vec![self.range_fence(pk, range)?, guard];
            let mut refs = Vec::with_capacity(batch.len());
            for ((target, sk), mut row) in batch {
                refs.push(AttributeValue::M(key(&target, &sk)));
                row.insert("stage".into(), string(stage));
                transaction.push(self.table.insert(row)?);
            }
            let mut reference = key(&stage_pk(stage), &format!("{chunk:016x}"));
            reference.insert("rows".into(), AttributeValue::L(refs.clone()));
            transaction.push(self.table.insert(reference)?);
            match self.commit_batch(queue, range, transaction).await {
                Err(BytesError::Backend {
                    kind: BackendErrorKind::Permanent,
                    ..
                }) => {
                    // A staged index row reserves its task ID. Detect committed
                    // collisions, or retry after a concurrent reservation settles.
                    for target in refs {
                        let row = target.as_m().expect("task key");
                        if let Some(existing) = self
                            .table
                            .get(get_str(row, "pk")?, get_str(row, "sk")?)
                            .await?
                        {
                            let owner = get_str(&existing, "stage")?;
                            if self.visible(&existing, &mut HashMap::new()).await? {
                                return Err(bad_input("Matching task ID already exists"));
                            }
                            self.reap_stage(owner, unix_seconds() - 300).await?;
                            return Err(DynamoError::Busy(
                                "another Matching append reserved this task ID".into(),
                            )
                            .into());
                        }
                    }
                    return Err(
                        DynamoError::Busy("Matching stage changed during append".into()).into(),
                    );
                }
                result => result?,
            }
            chunk += 1;
        }
        self.commit_batch(
            queue,
            range,
            vec![
                self.range_fence(pk, range)?,
                self.stage_transition(stage, COMMITTED)?,
                self.table.insert(key(RECEIPTS, receipt))?,
            ],
        )
        .await
    }

    async fn commit_batch(
        &self,
        queue: &TaskListKeyBytes,
        range: i64,
        transaction: Vec<TransactWriteItem>,
    ) -> Result<()> {
        match self.table.transact(transaction).await {
            Err(error) if error.canceled_at(0) => Err(fenced(queue, range)),
            result => Ok(result?),
        }
    }

    fn stage_check(&self, stage: &str) -> super::super::Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .condition_check(
                ConditionCheck::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(STAGES, stage)))
                    .condition_expression("#phase = :pending")
                    .expression_attribute_names("#phase", PHASE)
                    .expression_attribute_values(":pending", string(PENDING))
                    .build()?,
            )
            .build())
    }

    fn stage_transition(
        &self,
        stage: &str,
        phase: &str,
    ) -> super::super::Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .update(
                Update::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(STAGES, stage)))
                    .condition_expression("#phase = :pending")
                    .expression_attribute_names("#phase", PHASE)
                    .update_expression("SET #phase = :phase")
                    .expression_attribute_values(":pending", string(PENDING))
                    .expression_attribute_values(":phase", string(phase))
                    .build()?,
            )
            .build())
    }

    pub(super) async fn visible(
        &self,
        row: &Item,
        phases: &mut HashMap<String, bool>,
    ) -> Result<bool> {
        let stage = get_str(row, "stage")?;
        if let Some(&committed) = phases.get(stage) {
            return Ok(committed);
        }
        let guard = self.table.get(STAGES, stage).await?;
        let committed =
            guard.as_ref().map(|row| get_str(row, PHASE)).transpose()? == Some(COMMITTED);
        phases.insert(stage.to_string(), committed);
        Ok(committed)
    }

    async fn abandon(&self, stage: &str) -> Result<()> {
        match self
            .table
            .transact(vec![self.stage_transition(stage, ABANDONED)?])
            .await
        {
            Ok(()) => self.clean_references(stage, true).await,
            Err(error) if error.canceled_at(0) => {
                let guard = self.table.get(STAGES, stage).await?;
                if guard.as_ref().map(|row| get_str(row, PHASE)).transpose()? == Some(ABANDONED) {
                    self.clean_references(stage, true).await?;
                }
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn clean_references(&self, stage: &str, delete_tasks: bool) -> Result<()> {
        let pk = stage_pk(stage);
        let mut start = None;
        loop {
            let page = self
                .table
                .query(&pk)
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(sdk_error)?;
            for reference in page.items.unwrap_or_default() {
                if delete_tasks {
                    let targets = reference
                        .get("rows")
                        .and_then(|v| v.as_l().ok())
                        .ok_or_else(|| {
                            DynamoError::Data("missing Matching stage task keys".into())
                        })?;
                    for target in targets {
                        let target = target.as_m().map_err(|_| {
                            DynamoError::Data("invalid Matching stage task key".into())
                        })?;
                        let delete = TransactWriteItem::builder()
                            .delete(
                                Delete::builder()
                                    .table_name(&self.table.name)
                                    .set_key(Some(target.clone()))
                                    .condition_expression("#stage = :stage")
                                    .expression_attribute_names("#stage", "stage")
                                    .expression_attribute_values(":stage", string(stage))
                                    .build()
                                    .map_err(DynamoError::from)?,
                            )
                            .build();
                        match self.table.transact(vec![delete]).await {
                            Ok(()) => {}
                            Err(error) if error.canceled_at(0) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                }
                self.table
                    .client
                    .delete_item()
                    .table_name(&self.table.name)
                    .set_key(Some(key(&pk, get_str(&reference, "sk")?)))
                    .send()
                    .await
                    .map_err(sdk_error)?;
            }
            start = page.last_evaluated_key;
            if start.is_none() {
                break;
            }
        }
        if delete_tasks {
            self.table
                .client
                .delete_item()
                .table_name(&self.table.name)
                .set_key(Some(key(STAGES, stage)))
                .send()
                .await
                .map_err(sdk_error)?;
        }
        Ok(())
    }

    async fn reap_stage(&self, stage: &str, cutoff: i64) -> Result<()> {
        if let Some(row) = self.table.get(STAGES, stage).await? {
            if get_i64(&row, "created")? <= cutoff {
                match get_str(&row, PHASE)? {
                    COMMITTED => self.clean_references(stage, false).await?,
                    _ => self.abandon(stage).await?,
                }
            }
        }
        Ok(())
    }

    /// Reclaim interrupted attempts. Use a cutoff older than the longest active append.
    pub fn reap_expired_stages(&self, older_than_unix_seconds: i64) -> Result<()> {
        self.driver.run(async {
            let mut start = None;
            loop {
                let page = self
                    .table
                    .query(STAGES)
                    .set_exclusive_start_key(start)
                    .filter_expression("#created <= :cutoff")
                    .expression_attribute_names("#created", "created")
                    .expression_attribute_values(":cutoff", number(older_than_unix_seconds))
                    .send()
                    .await
                    .map_err(sdk_error)?;
                for row in page.items.unwrap_or_default() {
                    self.reap_stage(get_str(&row, "sk")?, older_than_unix_seconds)
                        .await?;
                }
                start = page.last_evaluated_key;
                if start.is_none() {
                    return Ok(());
                }
            }
        })
    }
}

fn stage_pk(stage: &str) -> String {
    format!("matching-stage#{stage}")
}

fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
