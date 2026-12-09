use std::collections::{BTreeMap, BTreeSet};

mod contracts;
mod queues;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    history_contract::*,
    history_task_sql::{HistoryTaskPage, HistoryTaskQuery},
    sql_execution_store::validate_create_transition,
    sql_workflow_store::{validate_conflict, validate_update},
};

use super::publish::{check_shard, decode, digest, encode, error, load, Publication, Result};
use super::{get_str, key, sdk_error, string, DynamoTable, Item};

const CURRENT: &str = "current";
const REQUESTS: &str = "requests";
const TASK_REVISION: &str = "task-revision";
const REQUEST_LIFETIME_NS: i64 = 10_800_000_000_000;
const MAX_ATTEMPTS: usize = 4;

type TaskGroups = BTreeMap<HistoryTaskCategory, Vec<Task>>;
type TaskPosition = (i64, i64);

#[derive(Default, Serialize, Deserialize)]
struct TaskBatch(#[serde(with = "task_categories")] TaskGroups);

#[derive(Serialize, Deserialize)]
struct RequestOwner {
    run_id: String,
    expires_at: i64,
}

/// Native DynamoDB mutable-state operations. Service registration stays gated
/// while the rest of GoExecutionStore and the SDK lifecycle are validated.
#[derive(Clone, Debug)]
pub struct DynamoExecutionStore {
    table: DynamoTable,
    shard_id: i32,
    target_cluster: String,
}

#[derive(Serialize, Deserialize)]
struct CurrentRow {
    #[serde(flatten)]
    execution: CurrentExecution,
    #[serde(default)]
    workflow_id: Option<String>,
}

#[derive(Serialize)]
enum Write<'a> {
    Create(&'a CreateWorkflowExecutionRequest),
    Update(&'a UpdateWorkflowExecutionRequest),
    Resolve(&'a ConflictResolveWorkflowExecutionRequest),
    Tasks(&'a CreateHistoryTasksRequest),
}

struct WriteReceipt {
    sort_key: String,
    payload_digest: Option<String>,
}

impl WriteReceipt {
    fn new(op: &Write<'_>) -> Result<Self> {
        let payload_digest = digest(&encode(op)?);
        Ok(match op {
            Write::Update(request) => Self {
                sort_key: format!("v2#update#{}", request.mutation_id),
                payload_digest: Some(payload_digest),
            },
            Write::Resolve(request) => Self {
                sort_key: format!("v2#resolve#{}", request.mutation_id),
                payload_digest: Some(payload_digest),
            },
            _ => Self {
                sort_key: format!("v1#{payload_digest}"),
                payload_digest: None,
            },
        })
    }

    fn item(&self, partition: &str) -> Item {
        let mut item = key(partition, &self.sort_key);
        if let Some(digest) = &self.payload_digest {
            item.insert("payload_digest".into(), string(digest));
        }
        item
    }

    fn verify(&self, item: &Item) -> Result<()> {
        let Some(digest) = &self.payload_digest else {
            return Ok(());
        };
        if get_str(item, "payload_digest").map_err(error)? != digest.as_str() {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "workflow mutation ID was already used for a different payload".into(),
            ));
        }
        Ok(())
    }
}

impl DynamoExecutionStore {
    pub fn new(table: DynamoTable) -> Self {
        Self {
            table,
            shard_id: 0,
            target_cluster: String::new(),
        }
    }

    /// Set the scope for legacy task calls without an explicit shard or cluster.
    pub fn with_queue_scope(mut self, shard_id: i32, target_cluster: String) -> Self {
        self.shard_id = shard_id;
        self.target_cluster = target_cluster;
        self
    }

    pub async fn create_workflow_execution(
        &self,
        mut request: CreateWorkflowExecutionRequest,
    ) -> Result<CurrentExecution> {
        let timestamp = std::mem::take(&mut request.current_timestamp_unix_nanos);
        let snapshot = &request.new_workflow_snapshot;
        let info = &snapshot.execution_info;
        validate_workflow_state_close(info, true)?;
        let invalid = match request.mode {
            CreateWorkflowMode::Zombie => matches!(info.state, 0..=2),
            _ => matches!(info.state, 2 | 3),
        };
        if invalid {
            return Err(PersistenceError::Internal(format!(
                "invalid create mode {:?} for state {}",
                request.mode, info.state
            )));
        }
        self.write(
            request.shard_id,
            request.range_id,
            timestamp,
            Write::Create(&request),
        )
        .await?;
        current_from(info, snapshot.start_version, snapshot.last_write_version)
    }

    pub async fn update_workflow_execution(
        &self,
        mut request: UpdateWorkflowExecutionRequest,
    ) -> Result<()> {
        validate_update(&request)?;
        let timestamp = std::mem::take(&mut request.current_timestamp_unix_nanos);
        // Ownership is fenced on each attempt. The range can change when the
        // shard reacquires ownership and retries the same logical mutation.
        let range = std::mem::take(&mut request.range_id);
        self.write(request.shard_id, range, timestamp, Write::Update(&request))
            .await
    }

    pub async fn conflict_resolve_workflow_execution(
        &self,
        mut request: ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        validate_conflict(&request)?;
        let timestamp = std::mem::take(&mut request.current_timestamp_unix_nanos);
        let range = std::mem::take(&mut request.range_id);
        self.write(request.shard_id, range, timestamp, Write::Resolve(&request))
            .await
    }

    pub async fn create_history_tasks(&self, mut request: CreateHistoryTasksRequest) -> Result<()> {
        let timestamp = std::mem::take(&mut request.current_timestamp_unix_nanos);
        self.write(
            request.shard_id,
            request.range_id,
            timestamp,
            Write::Tasks(&request),
        )
        .await
    }

    pub async fn get_current_execution(
        &self,
        shard: i32,
        domain: &str,
        workflow: &str,
    ) -> Result<CurrentExecution> {
        let pk = workflow_key(shard, domain, workflow)?;
        let row = self.row(&pk, CURRENT).await?.ok_or_else(missing_current)?;
        load(&self.table, row).await
    }

    pub async fn get_workflow_execution(
        &self,
        shard: i32,
        domain: &str,
        workflow: &str,
        run: &str,
    ) -> Result<WorkflowSnapshot> {
        let pk = workflow_key(shard, domain, workflow)?;
        let sk = run_key(run)?;
        let row = self.row(&pk, &sk).await?.ok_or_else(missing_workflow)?;
        load(&self.table, row).await
    }

    /// Expire staging attempts older than the caller's chosen cutoff. Run with
    /// a cutoff that leaves headroom for the longest expected write.
    pub async fn reap_expired_stages(&self, older_than_unix_seconds: i64) -> Result<()> {
        super::publish::reap_stages(&self.table, older_than_unix_seconds).await
    }

    async fn write(&self, shard: i32, range: i64, timestamp: i64, op: Write<'_>) -> Result<()> {
        let partition = format!("history-write#{shard}");
        let receipt = WriteReceipt::new(&op)?;
        for _ in 0..MAX_ATTEMPTS {
            check_shard(&self.table, shard, range).await?;
            if self.has_receipt(&partition, &receipt).await? {
                return Ok(());
            }
            let mut publication = Publication::new(&self.table, shard, range)?;
            let planned = async {
                let tasks = self.plan(shard, timestamp, &op, &mut publication).await?;
                if !tasks.0.is_empty() {
                    self.plan_tasks(
                        &mut publication,
                        shard,
                        &partition,
                        &receipt.sort_key,
                        &tasks,
                    )
                    .await?;
                }
                Ok(())
            }
            .await;
            match planned {
                Ok(()) => {}
                Err(err) => {
                    // Another attempt may have committed during planning.
                    check_shard(&self.table, shard, range).await?;
                    if self.has_receipt(&partition, &receipt).await? {
                        return Ok(());
                    }
                    return Err(err);
                }
            }
            match publication.commit(receipt.item(&partition)).await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(err) => {
                    if let Ok(Some(row)) = self.row(&partition, &receipt.sort_key).await {
                        check_shard(&self.table, shard, range).await?;
                        receipt.verify(&row)?;
                        return Ok(());
                    }
                    return Err(err);
                }
            }
        }
        check_shard(&self.table, shard, range).await?;
        if self.has_receipt(&partition, &receipt).await? {
            return Ok(());
        }
        Err(PersistenceError::ServiceBusy(
            "mutable state changed during publication".into(),
        ))
    }

    async fn has_receipt(&self, partition: &str, receipt: &WriteReceipt) -> Result<bool> {
        let Some(row) = self.row(partition, &receipt.sort_key).await? else {
            return Ok(false);
        };
        receipt.verify(&row)?;
        Ok(true)
    }

    async fn plan(
        &self,
        shard: i32,
        timestamp: i64,
        op: &Write<'_>,
        publication: &mut Publication<'_>,
    ) -> Result<TaskBatch> {
        let mut changes = Vec::new();
        let (primary, mode, action) = match op {
            Write::Tasks(request) => return normalized_tasks([&request.tasks_by_category]),
            Write::Create(request) => {
                let snapshot = &request.new_workflow_snapshot;
                let info = &snapshot.execution_info;
                changes.push(Change::Snapshot(snapshot, false));
                (
                    info,
                    request.workflow_request_mode,
                    CurrentAction::Create(request),
                )
            }
            Write::Update(request) => {
                let mutation = &request.update_workflow_mutation;
                let info = &mutation.execution_info;
                changes.push(Change::Mutation(mutation));
                changes.extend(
                    request
                        .new_workflow_snapshot
                        .as_ref()
                        .map(|s| Change::Snapshot(s, false)),
                );
                let action = match request.mode {
                    UpdateWorkflowMode::IgnoreCurrent => CurrentAction::Ignore,
                    UpdateWorkflowMode::BypassCurrent => CurrentAction::Bypass(&info.run_id),
                    UpdateWorkflowMode::UpdateCurrent => {
                        let target = request
                            .new_workflow_snapshot
                            .as_ref()
                            .map_or(changes[0], |s| Change::Snapshot(s, false));
                        CurrentAction::Update(&info.run_id, target)
                    }
                };
                (info, request.workflow_request_mode, action)
            }
            Write::Resolve(request) => {
                let reset = &request.reset_workflow_snapshot;
                let info = &reset.execution_info;
                changes.push(Change::Snapshot(reset, true));
                changes.extend(
                    request
                        .current_workflow_mutation
                        .as_ref()
                        .map(Change::Mutation),
                );
                changes.extend(
                    request
                        .new_workflow_snapshot
                        .as_ref()
                        .map(|s| Change::Snapshot(s, false)),
                );
                let action = match request.mode {
                    ConflictResolveWorkflowMode::BypassCurrent => {
                        CurrentAction::Bypass(&info.run_id)
                    }
                    ConflictResolveWorkflowMode::UpdateCurrent => {
                        let previous = request
                            .current_workflow_mutation
                            .as_ref()
                            .map_or(&info.run_id, |m| &m.execution_info.run_id);
                        let target = request
                            .new_workflow_snapshot
                            .as_ref()
                            .map_or(changes[0], |s| Change::Snapshot(s, false));
                        CurrentAction::Update(previous, target)
                    }
                };
                (info, request.workflow_request_mode, action)
            }
        };
        let pk = workflow_key(shard, &primary.domain_id, &primary.workflow_id)?;
        let mut distinct = BTreeSet::new();
        for change in &changes {
            let info = change.info();
            let sk = run_key(&info.run_id)?;
            if workflow_key(shard, &info.domain_id, &info.workflow_id)? != pk
                || !distinct.insert(sk)
            {
                return Err(PersistenceError::InvalidPersistenceRequest(
                    "workflow write must address distinct runs within one workflow".into(),
                ));
            }
        }

        self.plan_requests(publication, &pk, &changes, mode, timestamp)
            .await?;
        self.plan_current(publication, &pk, action).await?;
        for change in &changes {
            self.plan_run(publication, &pk, *change).await?;
        }
        normalized_tasks(changes.iter().map(|change| change.tasks()))
    }

    async fn plan_current(
        &self,
        publication: &mut Publication<'_>,
        pk: &str,
        action: CurrentAction<'_>,
    ) -> Result<()> {
        if matches!(action, CurrentAction::Ignore) {
            return Ok(());
        }
        let old = self.row(pk, CURRENT).await?;
        let current: Option<CurrentExecution> = match &old {
            Some(row) => Some(load(&self.table, row.clone()).await?),
            None => None,
        };
        let target = match action {
            CurrentAction::Ignore => unreachable!(),
            CurrentAction::Create(request) => {
                let snapshot = &request.new_workflow_snapshot;
                let info = WorkflowExecutionInfo {
                    run_id: canonical_uuid(&snapshot.execution_info.run_id)?,
                    workflow_id: snapshot.execution_info.workflow_id.clone(),
                    ..Default::default()
                };
                let previous = if request.previous_run_id.is_empty() {
                    String::new()
                } else {
                    canonical_uuid(&request.previous_run_id)?
                };
                validate_create_transition(
                    request.mode,
                    &info,
                    &previous,
                    request.previous_last_write_version,
                    current.as_ref(),
                )?
                .then_some(Change::Snapshot(snapshot, false))
            }
            CurrentAction::Bypass(run) => {
                let run = canonical_uuid(run)?;
                if current.is_some_and(|current| current.run_id == run) {
                    return Err(PersistenceError::ConditionFailed(format!(
                        "run {run} is current"
                    )));
                }
                None
            }
            CurrentAction::Update(run, target) => {
                let run = canonical_uuid(run)?;
                let current = current.ok_or_else(missing_current)?;
                if current.run_id != run {
                    return Err(PersistenceError::CurrentWorkflowConditionFailed(format!(
                        "expected current run {run}, found {}",
                        current.run_id
                    )));
                }
                Some(target)
            }
        };
        if let Some(target) = target {
            publication.save(
                pk,
                CURRENT,
                old.as_ref(),
                &CurrentRow {
                    execution: target.current()?,
                    workflow_id: Some(target.info().workflow_id.clone()),
                },
            )
        } else {
            publication.check(pk, CURRENT, old.as_ref())
        }
    }

    async fn plan_run(
        &self,
        publication: &mut Publication<'_>,
        pk: &str,
        change: Change<'_>,
    ) -> Result<()> {
        let info = change.info();
        if !info.backoff_coefficient.is_finite() || !info.jitter_coefficient.is_finite() {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "non-finite retry coefficient".into(),
            ));
        }
        let sk = run_key(&info.run_id)?;
        let old = self.row(pk, &sk).await?;
        let mut snapshot = match change {
            Change::Snapshot(snapshot, false) => {
                validate_workflow_state_close(info, true)?;
                if old.is_some() {
                    return Err(PersistenceError::ConditionFailed(format!(
                        "execution {} already exists",
                        info.run_id
                    )));
                }
                snapshot.clone()
            }
            Change::Snapshot(snapshot, true) => {
                validate_workflow_state_close(info, false)?;
                let previous = self
                    .load_condition(old.as_ref(), snapshot.condition)
                    .await?;
                let mut reset = snapshot.clone();
                reset.buffered_events.clear();
                reset.workflow_timer_tasks =
                    merge_timer_tasks(previous.workflow_timer_tasks, &reset.workflow_timer_tasks);
                if reset
                    .execution_info
                    .active_cluster_selection_policy
                    .is_none()
                {
                    reset.execution_info.active_cluster_selection_policy =
                        previous.execution_info.active_cluster_selection_policy;
                }
                reset
            }
            Change::Mutation(mutation) => {
                validate_workflow_state_close(info, false)?;
                let previous = self
                    .load_condition(old.as_ref(), mutation.condition)
                    .await?;
                apply_mutation(previous, mutation)
            }
        };
        snapshot.execution_info.domain_id = canonical_uuid(&info.domain_id)?;
        snapshot.execution_info.run_id = canonical_uuid(&info.run_id)?;
        snapshot.tasks_by_category.clear();
        snapshot.workflow_requests.clear();
        snapshot.condition = 0;
        publication.save(pk, &sk, old.as_ref(), &snapshot)
    }

    async fn load_condition(&self, row: Option<&Item>, expected: i64) -> Result<WorkflowSnapshot> {
        let row = row.ok_or_else(missing_workflow)?;
        let snapshot: WorkflowSnapshot = load(&self.table, row.clone()).await?;
        let actual = snapshot.execution_info.next_event_id;
        if actual != expected {
            return Err(PersistenceError::ConditionFailed(format!(
                "NextEventID condition failed. Expected: {expected}, Actual: {actual}"
            )));
        }
        Ok(snapshot)
    }

    async fn plan_requests(
        &self,
        publication: &mut Publication<'_>,
        pk: &str,
        changes: &[Change<'_>],
        mode: WorkflowRequestMode,
        now: i64,
    ) -> Result<()> {
        if changes.iter().all(|change| change.requests().is_empty()) {
            return Ok(());
        }
        let old = self.row(pk, REQUESTS).await?;
        let mut owners: BTreeMap<String, RequestOwner> = match &old {
            Some(row) => load(&self.table, row.clone()).await?,
            None => BTreeMap::new(),
        };
        owners.retain(|_, owner| owner.expires_at > now);
        for change in changes {
            let run_id = canonical_uuid(&change.info().run_id)?;
            for request in change.requests() {
                if !(0..=3).contains(&request.request_type) {
                    return Err(PersistenceError::InvalidPersistenceRequest(format!(
                        "unknown workflow request type {}",
                        request.request_type
                    )));
                }
                let id = format!(
                    "{}#{}",
                    request.request_type,
                    canonical_uuid(&request.request_id)?
                );
                if mode == WorkflowRequestMode::New {
                    if let Some(owner) = owners.get(&id) {
                        return Err(PersistenceError::DuplicateRequest {
                            request_type: request.request_type,
                            run_id: owner.run_id.clone(),
                        });
                    }
                }
                owners.insert(
                    id,
                    RequestOwner {
                        run_id: run_id.clone(),
                        expires_at: now.saturating_add(REQUEST_LIFETIME_NS),
                    },
                );
            }
        }
        publication.save(pk, REQUESTS, old.as_ref(), &owners)
    }

    async fn plan_tasks(
        &self,
        publication: &mut Publication<'_>,
        shard: i32,
        write_partition: &str,
        receipt: &str,
        tasks: &TaskBatch,
    ) -> Result<()> {
        // The revision guards the uniqueness check even when two different
        // workflow operations publish the same queue key at the same time.
        let revision = self.row(write_partition, TASK_REVISION).await?;
        let partition = task_partition(shard);
        let mut start = None;
        loop {
            let page = self
                .table
                .query(&partition)
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for row in page.items.unwrap_or_default() {
                let TaskBatch(published) = load(&self.table, row).await?;
                for (category, group) in published {
                    if let Some(incoming) = tasks.0.get(&category) {
                        for task in group {
                            let key = task_position(&category, &task);
                            if let Ok(index) = incoming
                                .binary_search_by_key(&key, |task| task_position(&category, task))
                            {
                                if incoming[index] != task {
                                    return Err(task_conflict(key));
                                }
                            }
                        }
                    }
                }
            }
            start = page.last_evaluated_key.filter(|item| !item.is_empty());
            if start.is_none() {
                break;
            }
        }
        publication.save(write_partition, TASK_REVISION, revision.as_ref(), &())?;
        publication.save(&partition, receipt, None, tasks)
    }

    pub(super) async fn row(&self, pk: &str, sk: &str) -> Result<Option<Item>> {
        self.table.get(pk, sk).await.map_err(error)
    }

    /// Read published pending tasks in Cadence key order. Pages use an
    /// exclusive cursor and the caller's category-specific read bounds.
    pub async fn get_history_task_page(
        &self,
        request: HistoryTaskQuery,
    ) -> Result<HistoryTaskPage> {
        let page_size = usize::try_from(request.page_size)
            .ok()
            .filter(|size| *size != 0)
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
        let mut start = None;
        let mut pending = BTreeMap::new();
        let partition = task_partition(request.shard_id);
        let completed = completion_partition(request.shard_id, &request.category);
        loop {
            let page = self
                .table
                .query(&partition)
                .set_exclusive_start_key(start)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(error)?;
            for row in page.items.unwrap_or_default() {
                let TaskBatch(mut groups) = load(&self.table, row).await?;
                if let Some(tasks) = groups.remove(&request.category) {
                    for task in tasks {
                        let position = task_position(&request.category, &task);
                        if !task_in_range(&request, position)
                            || cursor.is_some_and(|last| position <= last)
                            || self.row(&completed, &task_key(position)).await?.is_some()
                        {
                            continue;
                        }
                        pending.insert(position, task);
                        if pending.len() > page_size + 1 {
                            pending.pop_last();
                        }
                    }
                }
            }
            start = page.last_evaluated_key.filter(|item| !item.is_empty());
            if start.is_none() {
                break;
            }
        }
        let has_more = pending.len() > page_size;
        if has_more {
            pending.pop_last();
        }
        let next_page_token = if has_more {
            encode(pending.last_key_value().expect("positive page size").0)?
        } else {
            Vec::new()
        };
        Ok(HistoryTaskPage {
            tasks: pending.into_values().collect(),
            next_page_token,
        })
    }

    /// Completion is idempotent. Shard task IDs are never reused, so a late
    /// replay of an already completed publication cannot resurrect its task.
    pub async fn complete_history_task(
        &self,
        shard: i32,
        category: HistoryTaskCategory,
        visibility_timestamp: i64,
        task_id: i64,
    ) -> Result<()> {
        let position = task_position(
            &category,
            &Task {
                task_id,
                visibility_timestamp_unix_nanos: visibility_timestamp,
                ..Task::default()
            },
        );
        self.table
            .client
            .put_item()
            .table_name(&self.table.name)
            .set_item(Some(key(
                &completion_partition(shard, &category),
                &task_key(position),
            )))
            .send()
            .await
            .map_err(sdk_error)
            .map_err(error)?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Change<'a> {
    Snapshot(&'a WorkflowSnapshot, bool),
    Mutation(&'a WorkflowMutation),
}

impl<'a> Change<'a> {
    fn info(self) -> &'a WorkflowExecutionInfo {
        match self {
            Self::Snapshot(s, _) => &s.execution_info,
            Self::Mutation(m) => &m.execution_info,
        }
    }

    fn tasks(self) -> &'a TaskGroups {
        match self {
            Self::Snapshot(s, _) => &s.tasks_by_category,
            Self::Mutation(m) => &m.tasks_by_category,
        }
    }

    fn requests(self) -> &'a [WorkflowRequest] {
        match self {
            Self::Snapshot(s, _) => &s.workflow_requests,
            Self::Mutation(m) => &m.workflow_requests,
        }
    }

    fn current(self) -> Result<CurrentExecution> {
        let (start, last) = match self {
            Self::Snapshot(s, _) => (s.start_version, s.last_write_version),
            Self::Mutation(m) => (m.start_version, m.last_write_version),
        };
        current_from(self.info(), start, last)
    }
}

enum CurrentAction<'a> {
    Ignore,
    Create(&'a CreateWorkflowExecutionRequest),
    Bypass(&'a str),
    Update(&'a str, Change<'a>),
}

fn current_from(
    info: &WorkflowExecutionInfo,
    start_version: i64,
    last_write_version: i64,
) -> Result<CurrentExecution> {
    Ok(CurrentExecution {
        run_id: canonical_uuid(&info.run_id)?,
        create_request_id: info.create_request_id.clone(),
        state: info.state,
        close_status: info.close_status,
        start_version,
        last_write_version,
    })
}

fn apply_mutation(mut state: WorkflowSnapshot, m: &WorkflowMutation) -> WorkflowSnapshot {
    let old_policy = state.execution_info.active_cluster_selection_policy.take();
    state.execution_info = m.execution_info.clone();
    state.execution_info.active_cluster_selection_policy = state
        .execution_info
        .active_cluster_selection_policy
        .or(old_policy);
    state.start_version = m.start_version;
    state.last_write_version = m.last_write_version;
    state.version_histories = m.version_histories.clone();
    state.checksum = m.checksum.clone();
    let (activity_upserts, timer_upserts) = (
        upserts(
            &mut state.activity_infos,
            &m.upsert_activity_infos,
            &m.rewrite_activity_infos,
        ),
        upserts(
            &mut state.timer_infos,
            &m.upsert_timer_infos,
            &m.rewrite_timer_infos,
        ),
    );
    let activity_deletes = if m.rewrite_activity_infos.is_empty() {
        &m.delete_activity_infos[..]
    } else {
        &[]
    };
    let timer_deletes = if m.rewrite_timer_infos.is_empty() {
        &m.delete_timer_infos[..]
    } else {
        &[]
    };
    merge_blobs(
        &mut state.activity_infos,
        activity_upserts,
        activity_deletes,
    );
    merge_blobs(&mut state.timer_infos, timer_upserts, timer_deletes);
    for entry in activity_upserts {
        match m.activity_heartbeats.get(&entry.key) {
            Some(heartbeat) => {
                state
                    .activity_heartbeats
                    .insert(entry.key, heartbeat.clone());
            }
            None => {
                state.activity_heartbeats.remove(&entry.key);
            }
        }
    }
    state.activity_heartbeats.retain(|id, _| {
        state
            .activity_infos
            .binary_search_by_key(id, |item| item.key)
            .is_ok()
    });
    merge_blobs(
        &mut state.child_execution_infos,
        &m.upsert_child_execution_infos,
        &m.delete_child_execution_infos,
    );
    merge_blobs(
        &mut state.request_cancel_infos,
        &m.upsert_request_cancel_infos,
        &m.delete_request_cancel_infos,
    );
    merge_blobs(
        &mut state.signal_infos,
        &m.upsert_signal_infos,
        &m.delete_signal_infos,
    );
    merge_entries(
        &mut state.semaphore_infos,
        &m.upsert_semaphore_infos,
        &m.delete_semaphore_infos,
        |s| s.initiated_id,
    );
    merge_entries(
        &mut state.signal_requested_ids,
        &m.upsert_signal_requested_ids,
        &m.delete_signal_requested_ids,
        Clone::clone,
    );
    state.workflow_timer_tasks =
        merge_timer_tasks(state.workflow_timer_tasks, &m.workflow_timer_tasks);
    if m.clear_buffered_events {
        state.buffered_events.clear();
    } else if let Some(events) = &m.new_buffered_events {
        state.buffered_events.push(events.clone());
    }
    state
}

fn upserts<'a, K>(
    existing: &mut Vec<KeyedBlob<K>>,
    updates: &'a [KeyedBlob<K>],
    rewrite: &'a [KeyedBlob<K>],
) -> &'a [KeyedBlob<K>] {
    if rewrite.is_empty() {
        updates
    } else {
        existing.clear();
        rewrite
    }
}

fn merge_blobs<K: Clone + Ord>(
    entries: &mut Vec<KeyedBlob<K>>,
    updates: &[KeyedBlob<K>],
    deletes: &[K],
) {
    merge_entries(entries, updates, deletes, |entry| entry.key.clone());
}

fn merge_entries<T: Clone, K: Ord>(
    entries: &mut Vec<T>,
    updates: &[T],
    deletes: &[K],
    key: impl Fn(&T) -> K,
) {
    let mut merged: BTreeMap<_, _> = entries
        .drain(..)
        .map(|entry| (key(&entry), entry))
        .collect();
    merged.extend(updates.iter().map(|entry| (key(entry), entry.clone())));
    for id in deletes {
        merged.remove(id);
    }
    entries.extend(merged.into_values());
}

fn merge_timer_tasks(
    mut previous: Vec<HistoryTaskKey>,
    updates: &[HistoryTaskKey],
) -> Vec<HistoryTaskKey> {
    merge_entries(&mut previous, updates, &[], |key| {
        (key.version, key.task_id)
    });
    previous
}

fn normalized_tasks<'a>(groups: impl IntoIterator<Item = &'a TaskGroups>) -> Result<TaskBatch> {
    let mut combined: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
    for group in groups {
        for (category, tasks) in group {
            for task in tasks {
                let entries = combined.entry(category.clone()).or_default();
                let position = task_position(category, task);
                if entries
                    .insert(position, task.clone())
                    .is_some_and(|old| old != *task)
                {
                    return Err(task_conflict(position));
                }
            }
        }
    }
    Ok(TaskBatch(
        combined
            .into_iter()
            .map(|(category, entries)| (category, entries.into_values().collect()))
            .collect(),
    ))
}

fn task_conflict(position: TaskPosition) -> PersistenceError {
    PersistenceError::ConditionFailed(format!("different History tasks share key {position:?}"))
}

fn task_position(category: &HistoryTaskCategory, task: &Task) -> TaskPosition {
    let timestamp = if category.category_type == 2 {
        task.visibility_timestamp_unix_nanos
    } else {
        0
    };
    (timestamp, task.task_id)
}

fn task_in_range(request: &HistoryTaskQuery, (timestamp, id): TaskPosition) -> bool {
    if request.category.category_type == 2 {
        (request.min_timestamp_unix_nanos..request.max_timestamp_unix_nanos).contains(&timestamp)
    } else {
        (request.min_task_id..request.max_task_id).contains(&id)
    }
}

fn task_partition(shard: i32) -> String {
    format!("history-task-batches#{shard}")
}

fn completion_partition(shard: i32, category: &HistoryTaskCategory) -> String {
    format!(
        "history-task-completed#{shard}#{}#{}",
        category.category_type, category.category_id
    )
}

fn task_key((timestamp, id): TaskPosition) -> String {
    format!("{timestamp}#{id}")
}

fn workflow_key(shard: i32, domain: &str, workflow: &str) -> Result<String> {
    Ok(format!(
        "history-execution#{shard}#{}#{}",
        canonical_uuid(domain)?,
        digest(workflow.as_bytes())
    ))
}

fn run_key(run: &str) -> Result<String> {
    Ok(format!("run#{}", canonical_uuid(run)?))
}

fn canonical_uuid(id: &str) -> Result<String> {
    Uuid::parse_str(id)
        .map(|id| id.to_string())
        .map_err(|err| PersistenceError::InvalidArgument(err.to_string()))
}

fn missing_current() -> PersistenceError {
    PersistenceError::EntityNotExists("current execution not found".into())
}

fn missing_workflow() -> PersistenceError {
    PersistenceError::EntityNotExists("workflow execution not found".into())
}
