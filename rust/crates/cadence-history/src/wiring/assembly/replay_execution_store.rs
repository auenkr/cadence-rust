//! Single-shard in-memory execution store for engine tests and live performance evaluation.
//! The evaluation retains SQL event history and is never selected by the default build.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;
use cadence_persistence::history_contract as pc;
use cadence_persistence::history_sql::{
    decode_history_node_page_token, encode_history_node_page_token, HistoryPersistenceError,
    ShardRow, ShardStore as RowShardStore,
};
use cadence_persistence::history_task_sql::{HistoryTaskPage, HistoryTaskQuery};
use pc::PersistenceError;

#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use tokio::sync::Notify;

#[cfg(test)]
use super::real_engine_harness::DOMAIN_ID;

type RunKey = (String, String, String);
#[cfg(test)]
pub type ConflictHook = Box<dyn FnOnce(&mut HashMap<RunKey, pc::WorkflowSnapshot>) + Send>;
#[cfg(test)]
pub type PersistencePause = (Arc<Notify>, Arc<Notify>);

#[derive(Default)]
pub struct Inner {
    shard_row: Option<ShardRow>,
    // Present for the single-shard, lease-fenced test mode.
    queue_index: Option<TaskIndex>,
    pub runs: HashMap<RunKey, pc::WorkflowSnapshot>,
    pub current: HashMap<(String, String), pc::CurrentExecution>,
    pub transfer: Vec<pc::Task>,
    pub timer: Vec<pc::Task>,
    #[cfg(test)]
    pub updates: usize,
    #[cfg(test)]
    pub fail_updates: usize,
    /// Errors returned (FIFO) by the next create/update calls instead of touching state (gomock `.Return(nil, err)`).
    #[cfg(test)]
    pub create_errors: std::collections::VecDeque<PersistenceError>,
    #[cfg(test)]
    pub update_errors: std::collections::VecDeque<PersistenceError>,
    /// Errors returned (FIFO) by the next get_workflow_execution calls (gomock `Return(nil, err)` on GetWorkflowExecution).
    #[cfg(test)]
    pub get_errors: std::collections::VecDeque<PersistenceError>,
    /// Competing-writer hooks: the next update runs the hook against the stored runs and fails with ConditionFailed
    /// (Go tests: UpdateWorkflowExecution returns ConditionFailedError and the next GetWorkflowExecution shows newer state).
    #[cfg(test)]
    pub conflict_hooks: std::collections::VecDeque<ConflictHook>,
    /// Recorded create requests: (mode name, previous run id, previous last write version).
    #[cfg(test)]
    pub create_calls: Vec<(&'static str, String, i64)>,
    /// Recorded DLQ calls: (operation, shard id).
    #[cfg(test)]
    pub dlq_calls: Vec<(&'static str, i32)>,
}

/// In-memory execution store: create/get/update/current-execution plus task capture.
#[derive(Default)]
pub struct MemExecutions {
    pub inner: Mutex<Inner>,
    #[cfg(test)]
    pub update_pause: Mutex<Option<PersistencePause>>,
    #[cfg(test)]
    pub create_pause: Mutex<Option<PersistencePause>>,
}

fn merge_keyed<K: Clone + Ord>(
    dst: &mut Vec<pc::KeyedBlob<K>>,
    upserts: &[pc::KeyedBlob<K>],
    deletes: &[K],
) {
    dst.retain(|x| !deletes.contains(&x.key) && !upserts.iter().any(|u| u.key == x.key));
    dst.extend(upserts.iter().cloned());
    dst.sort_by(|a, b| a.key.cmp(&b.key));
}

const TRANSFER_CATEGORY: pc::HistoryTaskCategory = pc::HistoryTaskCategory {
    category_type: 1,
    category_id: 1,
};

const TIMER_CATEGORY: pc::HistoryTaskCategory = pc::HistoryTaskCategory {
    category_type: 2,
    category_id: 2,
};

#[derive(Default)]
struct TaskIndex {
    transfer: BTreeMap<i64, pc::Task>,
    timer: BTreeMap<(i64, i64), pc::Task>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct TimerCursor {
    #[serde(rename = "TaskID")]
    task_id: i64,
    #[serde(rename = "Timestamp")]
    timestamp: chrono::DateTime<chrono::Utc>,
}

fn stage_task<K: Ord + Copy>(
    persisted: &BTreeMap<K, pc::Task>,
    staged: &mut BTreeMap<K, pc::Task>,
    key: K,
    task: &pc::Task,
) -> Result<(), PersistenceError> {
    if persisted.contains_key(&key) || staged.insert(key, task.clone()).is_some() {
        return Err(PersistenceError::Internal(format!(
            "duplicate history task {}",
            task.task_id
        )));
    }
    Ok(())
}

fn index_tasks<'a>(
    index: &mut Option<TaskIndex>,
    batches: impl IntoIterator<Item = &'a BTreeMap<pc::HistoryTaskCategory, Vec<pc::Task>>>,
) -> Result<(), PersistenceError> {
    let Some(index) = index else {
        return Ok(());
    };
    let mut staged = TaskIndex::default();
    for (category, tasks) in batches.into_iter().flatten() {
        for task in tasks {
            match *category {
                TRANSFER_CATEGORY => {
                    stage_task(&index.transfer, &mut staged.transfer, task.task_id, task)?
                }
                TIMER_CATEGORY => stage_task(
                    &index.timer,
                    &mut staged.timer,
                    (task.visibility_timestamp_unix_nanos, task.task_id),
                    task,
                )?,
                _ => {}
            }
        }
    }
    index.transfer.extend(staged.transfer);
    index.timer.extend(staged.timer);
    Ok(())
}

fn timer_page(
    index: &BTreeMap<(i64, i64), pc::Task>,
    query: &HistoryTaskQuery,
) -> Result<HistoryTaskPage, PersistenceError> {
    let min = if query.next_page_token.is_empty() {
        (query.min_timestamp_unix_nanos, i64::MIN)
    } else {
        let cursor: TimerCursor = serde_json::from_slice(&query.next_page_token)
            .map_err(|error| PersistenceError::Internal(error.to_string()))?;
        let nanos = cursor.timestamp.timestamp_nanos_opt().ok_or_else(|| {
            PersistenceError::Internal("timer continuation timestamp out of range".into())
        })?;
        (nanos, cursor.task_id)
    };
    // SQL uses only the timestamp at the exclusive upper bound.
    let max = (query.max_timestamp_unix_nanos, i64::MIN);
    if min >= max {
        return Ok(HistoryTaskPage::default());
    }

    let mut rows = index.range(min..max);
    let tasks = rows
        .by_ref()
        .take(query.page_size.max(0) as usize)
        .map(|(_, task)| task.clone())
        .collect();
    let next_page_token = match rows.next() {
        Some((&(nanos, task_id), _)) => serde_json::to_vec(&TimerCursor {
            task_id,
            timestamp: chrono::DateTime::from_timestamp_nanos(nanos),
        })
        .map_err(|error| PersistenceError::Internal(error.to_string()))?,
        None => Vec::new(),
    };
    Ok(HistoryTaskPage {
        tasks,
        next_page_token,
    })
}

fn complete_range<K: Ord + Copy>(
    index: &mut BTreeMap<K, pc::Task>,
    min: K,
    max: K,
    limit: usize,
) -> u64 {
    if min >= max {
        return 0;
    }
    let ids: Vec<_> = index
        .range(min..max)
        .take(limit)
        .map(|(id, _)| *id)
        .collect();
    for id in &ids {
        index.remove(id);
    }
    ids.len() as u64
}

fn store_tasks(inner: &mut Inner, tasks: &BTreeMap<pc::HistoryTaskCategory, Vec<pc::Task>>) {
    for (cat, ts) in tasks {
        match cat.category_type {
            1 if cat != &TRANSFER_CATEGORY || inner.queue_index.is_none() => {
                inner.transfer.extend(ts.iter().cloned())
            }
            2 if cat != &TIMER_CATEGORY || inner.queue_index.is_none() => {
                inner.timer.extend(ts.iter().cloned())
            }
            _ => {}
        }
    }
}

fn apply_mutation(snap: &mut pc::WorkflowSnapshot, m: &pc::WorkflowMutation) {
    snap.execution_info = m.execution_info.clone();
    snap.version_histories = m.version_histories.clone();
    snap.start_version = m.start_version;
    snap.last_write_version = m.last_write_version;
    merge_keyed(
        &mut snap.activity_infos,
        &m.upsert_activity_infos,
        &m.delete_activity_infos,
    );
    merge_keyed(
        &mut snap.timer_infos,
        &m.upsert_timer_infos,
        &m.delete_timer_infos,
    );
    merge_keyed(
        &mut snap.child_execution_infos,
        &m.upsert_child_execution_infos,
        &m.delete_child_execution_infos,
    );
    merge_keyed(
        &mut snap.request_cancel_infos,
        &m.upsert_request_cancel_infos,
        &m.delete_request_cancel_infos,
    );
    merge_keyed(
        &mut snap.signal_infos,
        &m.upsert_signal_infos,
        &m.delete_signal_infos,
    );
    snap.semaphore_infos.retain(|hold| {
        !m.delete_semaphore_infos.contains(&hold.initiated_id)
            && !m
                .upsert_semaphore_infos
                .iter()
                .any(|update| update.initiated_id == hold.initiated_id)
    });
    snap.semaphore_infos
        .extend(m.upsert_semaphore_infos.iter().cloned());
    snap.signal_requested_ids
        .retain(|x| !m.delete_signal_requested_ids.contains(x));
    for id in &m.upsert_signal_requested_ids {
        if !snap.signal_requested_ids.contains(id) {
            snap.signal_requested_ids.push(id.clone());
        }
    }
    if m.clear_buffered_events {
        snap.buffered_events.clear();
    }
    if let Some(b) = &m.new_buffered_events {
        snap.buffered_events.push(b.clone());
    }
    snap.checksum = m.checksum.clone();
    snap.condition = m.condition;
    snap.workflow_requests
        .extend(m.workflow_requests.iter().cloned());
}

impl MemExecutions {
    pub(super) fn with_shared_shard_lease() -> Self {
        Self {
            inner: Mutex::new(Inner {
                queue_index: Some(TaskIndex::default()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[cfg(test)]
    pub(super) fn has_shared_shard_lease(&self) -> bool {
        self.inner.lock().unwrap().queue_index.is_some()
    }

    fn check_shard_range(
        inner: &Inner,
        shard_id: i32,
        range_id: i64,
    ) -> Result<(), PersistenceError> {
        if inner.queue_index.is_none() {
            return Ok(());
        }
        let row = inner
            .shard_row
            .as_ref()
            .filter(|row| row.shard_id == shard_id)
            .ok_or_else(|| {
                PersistenceError::Internal(format!(
                    "Failed to lock shard with ID {shard_id} that does not exist."
                ))
            })?;
        if row.range_id != range_id {
            return Err(PersistenceError::ShardOwnershipLost {
                shard_id,
                expected_range_id: range_id,
                actual_range_id: row.range_id,
            });
        }
        Ok(())
    }

    fn set_current(
        inner: &mut Inner,
        info: &pc::WorkflowExecutionInfo,
        start_version: i64,
        last_write: i64,
    ) {
        inner.current.insert(
            (info.domain_id.clone(), info.workflow_id.clone()),
            pc::CurrentExecution {
                run_id: info.run_id.clone(),
                create_request_id: info.create_request_id.clone(),
                state: info.state,
                close_status: info.close_status,
                start_version,
                last_write_version: last_write,
            },
        );
    }
    #[cfg(test)]
    pub fn snapshot(&self, wf: &str, run: &str) -> Option<pc::WorkflowSnapshot> {
        self.inner
            .lock()
            .unwrap()
            .runs
            .get(&(DOMAIN_ID.into(), wf.into(), run.into()))
            .cloned()
    }
    /// Decoded child execution infos of a run (ordered by initiated event id).
    #[cfg(test)]
    pub fn child_infos(&self, wf: &str, run: &str) -> Vec<pc::ChildExecutionInfo> {
        let snap = self.snapshot(wf, run).expect("snapshot");
        snap.child_execution_infos
            .iter()
            .map(|b| {
                let enc = cadence_persistence::sqlblobs::Encoding::parse(&b.value.encoding)
                    .expect("encoding");
                let st = enc.decode(&b.value.data).expect("decode");
                cadence_persistence::sqlblobs::child_execution_info_from_struct(&st)
                    .expect("child info")
            })
            .collect()
    }
    #[cfg(test)]
    pub fn current_run(&self, wf: &str) -> Option<pc::CurrentExecution> {
        self.inner
            .lock()
            .unwrap()
            .current
            .get(&(DOMAIN_ID.to_string(), wf.to_string()))
            .cloned()
    }
    #[cfg(test)]
    pub fn transfer_types(&self) -> Vec<i32> {
        let inner = self.inner.lock().unwrap();
        match &inner.queue_index {
            Some(index) => index.transfer.values().map(|task| task.task_type).collect(),
            None => inner.transfer.iter().map(|task| task.task_type).collect(),
        }
    }
    #[cfg(test)]
    pub fn timer_types(&self) -> Vec<i32> {
        let inner = self.inner.lock().unwrap();
        match &inner.queue_index {
            Some(index) => index.timer.values().map(|task| task.task_type).collect(),
            None => inner.timer.iter().map(|task| task.task_type).collect(),
        }
    }
}

#[async_trait]
impl pc::GoExecutionStore for MemExecutions {
    async fn create_workflow_execution(
        &self,
        r: pc::CreateWorkflowExecutionRequest,
    ) -> Result<pc::CurrentExecution, PersistenceError> {
        #[cfg(test)]
        {
            let pause = self.create_pause.lock().unwrap().clone();
            if let Some((entered, resume)) = pause {
                entered.notify_one();
                resume.notified().await;
            }
        }
        let mut g = self.inner.lock().unwrap();
        Self::check_shard_range(&g, r.shard_id, r.range_id)?;
        #[cfg(test)]
        {
            let mode_name = match r.mode {
                pc::CreateWorkflowMode::BrandNew => "BrandNew",
                pc::CreateWorkflowMode::WorkflowIdReuse => "WorkflowIdReuse",
                pc::CreateWorkflowMode::ContinueAsNew => "ContinueAsNew",
                pc::CreateWorkflowMode::Zombie => "Zombie",
            };
            g.create_calls.push((
                mode_name,
                r.previous_run_id.clone(),
                r.previous_last_write_version,
            ));
            if let Some(e) = g.create_errors.pop_front() {
                return Err(e);
            }
        }
        let s = r.new_workflow_snapshot;
        let info = s.execution_info.clone();
        let key_cur = (info.domain_id.clone(), info.workflow_id.clone());
        if let Some(cur) = g.current.get(&key_cur).cloned() {
            match r.mode {
                pc::CreateWorkflowMode::BrandNew => {
                    return Err(PersistenceError::WorkflowAlreadyStarted {
                        message: "Workflow execution already running.".into(),
                        start_request_id: cur.create_request_id,
                        run_id: cur.run_id,
                        state: cur.state,
                        close_status: cur.close_status,
                        last_write_version: cur.last_write_version,
                    })
                }
                pc::CreateWorkflowMode::WorkflowIdReuse | pc::CreateWorkflowMode::ContinueAsNew => {
                    if cur.run_id != r.previous_run_id {
                        return Err(PersistenceError::CurrentWorkflowConditionFailed(format!(
                            "current run {} != previous {}",
                            cur.run_id, r.previous_run_id
                        )));
                    }
                }
                pc::CreateWorkflowMode::Zombie => {}
            }
        } else if matches!(
            r.mode,
            pc::CreateWorkflowMode::WorkflowIdReuse | pc::CreateWorkflowMode::ContinueAsNew
        ) {
            return Err(PersistenceError::CurrentWorkflowConditionFailed(
                "no current run".into(),
            ));
        }
        index_tasks(&mut g.queue_index, [&s.tasks_by_category])?;
        store_tasks(&mut g, &s.tasks_by_category);
        if !matches!(r.mode, pc::CreateWorkflowMode::Zombie) {
            Self::set_current(&mut g, &info, s.start_version, s.last_write_version);
        }
        let out = pc::CurrentExecution {
            run_id: info.run_id.clone(),
            ..Default::default()
        };
        g.runs.insert(
            (
                info.domain_id.clone(),
                info.workflow_id.clone(),
                info.run_id.clone(),
            ),
            s,
        );
        Ok(out)
    }
    async fn get_workflow_execution(
        &self,
        _: i32,
        d: String,
        w: String,
        r: String,
        _: i64,
    ) -> Result<pc::WorkflowSnapshot, PersistenceError> {
        let mut inner = self.inner.lock().unwrap();
        let g = &mut *inner;
        #[cfg(test)]
        if let Some(e) = g.get_errors.pop_front() {
            return Err(e);
        }
        g.runs
            .get(&(d, w, r))
            .cloned()
            .ok_or_else(|| PersistenceError::EntityNotExists("workflow execution not found".into()))
    }
    async fn update_workflow_execution(
        &self,
        r: pc::UpdateWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        #[cfg(test)]
        {
            let pause = self.update_pause.lock().unwrap().clone();
            if let Some((entered, resume)) = pause {
                entered.notify_one();
                resume.notified().await;
            }
        }
        let mut inner = self.inner.lock().unwrap();
        let g = &mut *inner;
        Self::check_shard_range(g, r.shard_id, r.range_id)?;
        #[cfg(test)]
        {
            if let Some(e) = g.update_errors.pop_front() {
                return Err(e);
            }
            if let Some(hook) = g.conflict_hooks.pop_front() {
                hook(&mut g.runs);
                return Err(PersistenceError::ConditionFailed(
                    "injected competing writer".into(),
                ));
            }
            if g.fail_updates > 0 {
                g.fail_updates -= 1;
                return Err(PersistenceError::Internal("injected update failure".into()));
            }
        }
        let m = r.update_workflow_mutation;
        let info = &m.execution_info;
        let key = (
            info.domain_id.clone(),
            info.workflow_id.clone(),
            info.run_id.clone(),
        );
        let Some(snap) = g.runs.get_mut(&key) else {
            return Err(PersistenceError::EntityNotExists(
                "workflow execution not found".into(),
            ));
        };
        // Go's DB condition is the stored next_event_id.
        if snap.execution_info.next_event_id != m.condition {
            return Err(PersistenceError::ConditionFailed(format!(
                "condition {} != {}",
                snap.execution_info.next_event_id, m.condition
            )));
        }
        index_tasks(
            &mut g.queue_index,
            std::iter::once(&m.tasks_by_category).chain(
                r.new_workflow_snapshot
                    .iter()
                    .map(|next| &next.tasks_by_category),
            ),
        )?;
        apply_mutation(snap, &m);
        snap.condition = snap.execution_info.next_event_id;
        store_tasks(g, &m.tasks_by_category);
        if matches!(r.mode, pc::UpdateWorkflowMode::UpdateCurrent) {
            Self::set_current(g, info, m.start_version, m.last_write_version);
        }
        if let Some(n) = r.new_workflow_snapshot {
            let ni = n.execution_info.clone();
            store_tasks(g, &n.tasks_by_category);
            Self::set_current(g, &ni, n.start_version, n.last_write_version);
            g.runs.insert(
                (
                    ni.domain_id.clone(),
                    ni.workflow_id.clone(),
                    ni.run_id.clone(),
                ),
                n,
            );
        }
        #[cfg(test)]
        {
            g.updates += 1;
        }
        Ok(())
    }
    /// Go `sqlExecutionStore.ConflictResolveWorkflowExecution`: validate mode, assert/update the current
    /// record, replace the reset run, apply the optional current mutation and insert the optional new run.
    async fn conflict_resolve_workflow_execution(
        &self,
        r: pc::ConflictResolveWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        let mut g = self.inner.lock().unwrap();
        Self::check_shard_range(&g, r.shard_id, r.range_id)?;
        let reset = r.reset_workflow_snapshot;
        let cur_wf = r.current_workflow_mutation;
        let new_wf = r.new_workflow_snapshot;
        let rinfo = reset.execution_info.clone();
        let cur_key = (rinfo.domain_id.clone(), rinfo.workflow_id.clone());
        let current_row = g.current.get(&cur_key).cloned();
        let mut pending_current: Option<(pc::WorkflowExecutionInfo, i64, i64)> = None;
        // Go ValidateConflictResolveWorkflowModeState (subset relevant to the mode).
        match r.mode {
            pc::ConflictResolveWorkflowMode::BypassCurrent => {
                if current_row
                    .as_ref()
                    .map(|c| c.run_id == rinfo.run_id)
                    .unwrap_or(false)
                {
                    return Err(PersistenceError::CurrentWorkflowConditionFailed(format!(
                        "ConflictResolveWorkflowExecution: reset run {} is the current run",
                        rinfo.run_id
                    )));
                }
            }
            pc::ConflictResolveWorkflowMode::UpdateCurrent => {
                let (info, sv, lw) = match &new_wf {
                    Some(n) => (
                        n.execution_info.clone(),
                        n.start_version,
                        n.last_write_version,
                    ),
                    None => (rinfo.clone(), reset.start_version, reset.last_write_version),
                };
                let prev_run = cur_wf
                    .as_ref()
                    .map(|m| m.execution_info.run_id.clone())
                    .unwrap_or_else(|| rinfo.run_id.clone());
                match &current_row {
                    Some(c) if c.run_id == prev_run => {}
                    _ => {
                        return Err(PersistenceError::CurrentWorkflowConditionFailed(format!(
                            "ConflictResolveWorkflowExecution: current run is not {prev_run}"
                        )))
                    }
                }
                pending_current = Some((info, sv, lw));
            }
        }
        let key = (
            rinfo.domain_id.clone(),
            rinfo.workflow_id.clone(),
            rinfo.run_id.clone(),
        );
        match g.runs.get(&key) {
            None => {
                return Err(PersistenceError::EntityNotExists(
                    "workflow execution not found".into(),
                ))
            }
            Some(s) if s.execution_info.next_event_id != reset.condition => {
                return Err(PersistenceError::ConditionFailed(format!(
                    "condition {} != {}",
                    s.execution_info.next_event_id, reset.condition
                )));
            }
            _ => {}
        }
        // Check the current-run mutation before mutating anything (Go does all checks in one tx).
        if let Some(m) = &cur_wf {
            let k = (
                m.execution_info.domain_id.clone(),
                m.execution_info.workflow_id.clone(),
                m.execution_info.run_id.clone(),
            );
            match g.runs.get(&k) {
                None => {
                    return Err(PersistenceError::EntityNotExists(
                        "workflow execution not found".into(),
                    ))
                }
                Some(s) if s.execution_info.next_event_id != m.condition => {
                    return Err(PersistenceError::ConditionFailed(format!(
                        "condition {} != {}",
                        s.execution_info.next_event_id, m.condition
                    )));
                }
                _ => {}
            }
        }
        index_tasks(
            &mut g.queue_index,
            std::iter::once(&reset.tasks_by_category)
                .chain(cur_wf.iter().map(|mutation| &mutation.tasks_by_category))
                .chain(new_wf.iter().map(|next| &next.tasks_by_category)),
        )?;
        if let Some((info, sv, lw)) = pending_current {
            Self::set_current(&mut g, &info, sv, lw);
        }
        store_tasks(&mut g, &reset.tasks_by_category);
        let mut stored = reset;
        stored.condition = stored.execution_info.next_event_id;
        g.runs.insert(key, stored);
        if let Some(m) = cur_wf {
            let k = (
                m.execution_info.domain_id.clone(),
                m.execution_info.workflow_id.clone(),
                m.execution_info.run_id.clone(),
            );
            let Some(snap) = g.runs.get_mut(&k) else {
                return Err(PersistenceError::EntityNotExists(
                    "workflow execution not found".into(),
                ));
            };
            if snap.execution_info.next_event_id != m.condition {
                return Err(PersistenceError::ConditionFailed(format!(
                    "condition {} != {}",
                    snap.execution_info.next_event_id, m.condition
                )));
            }
            apply_mutation(snap, &m);
            snap.condition = snap.execution_info.next_event_id;
            store_tasks(&mut g, &m.tasks_by_category);
        }
        if let Some(n) = new_wf {
            let ni = n.execution_info.clone();
            store_tasks(&mut g, &n.tasks_by_category);
            g.runs.insert(
                (
                    ni.domain_id.clone(),
                    ni.workflow_id.clone(),
                    ni.run_id.clone(),
                ),
                n,
            );
        }
        #[cfg(test)]
        {
            g.updates += 1;
        }
        Ok(())
    }
    async fn delete_workflow_execution(
        &self,
        _: i32,
        d: String,
        w: String,
        r: String,
    ) -> Result<(), PersistenceError> {
        self.inner.lock().unwrap().runs.remove(&(d, w, r));
        Ok(())
    }
    async fn delete_current_workflow_execution(
        &self,
        _: i32,
        d: String,
        w: String,
        r: String,
    ) -> Result<(), PersistenceError> {
        let mut g = self.inner.lock().unwrap();
        if g.current
            .get(&(d.clone(), w.clone()))
            .map(|c| c.run_id == r)
            .unwrap_or(false)
        {
            g.current.remove(&(d, w));
        }
        Ok(())
    }
    async fn get_current_execution(
        &self,
        _: i32,
        d: String,
        w: String,
    ) -> Result<pc::CurrentExecution, PersistenceError> {
        let g = self.inner.lock().unwrap();
        let mut cur = g
            .current
            .get(&(d.clone(), w.clone()))
            .cloned()
            .ok_or_else(|| {
                PersistenceError::EntityNotExists("current workflow execution not found".into())
            })?;
        // The current record mirrors the run's state, like the SQL implementation.
        if let Some(s) = g.runs.get(&(d, w, cur.run_id.clone())) {
            cur.state = s.execution_info.state;
            cur.close_status = s.execution_info.close_status;
            cur.last_write_version = s.last_write_version;
        }
        Ok(cur)
    }
    async fn is_workflow_execution_exists(
        &self,
        _: i32,
        d: String,
        w: String,
        r: String,
    ) -> Result<bool, PersistenceError> {
        Ok(self.inner.lock().unwrap().runs.contains_key(&(d, w, r)))
    }
    async fn list_concrete_executions(
        &self,
        _: pc::ExecutionListFilter,
    ) -> Result<pc::ExecutionPage, PersistenceError> {
        Ok(Default::default())
    }
    async fn list_current_executions(
        &self,
        _: pc::ExecutionListFilter,
    ) -> Result<pc::ExecutionPage, PersistenceError> {
        Ok(Default::default())
    }
    async fn create_transfer_tasks(
        &self,
        _: i32,
        _: Vec<pc::TransferTask>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_transfer_tasks(
        &self,
        _: i32,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<Vec<pc::TransferTask>, PersistenceError> {
        Ok(vec![])
    }
    async fn complete_transfer_task(&self, _: i32, _: i64) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn create_failover_marker_tasks(
        &self,
        _: i32,
        _: Vec<pc::Task>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn create_history_tasks(
        &self,
        _: pc::CreateHistoryTasksRequest,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn create_timer_tasks(
        &self,
        _: i32,
        _: Vec<pc::TimerTask>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn select_timer_tasks(
        &self,
        _: i32,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<Vec<pc::TimerTask>, PersistenceError> {
        Ok(vec![])
    }
    async fn complete_timer_task(&self, _: i32, _: i64, _: i64) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn select_workflow_timer_tasks(
        &self,
        _: pc::SelectWorkflowTimerTasksRequest,
    ) -> Result<Vec<pc::HistoryTaskKey>, PersistenceError> {
        Ok(vec![])
    }
    async fn create_replication_tasks(
        &self,
        _: i32,
        _: Vec<pc::ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_replication_tasks(
        &self,
        _: i32,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<Vec<pc::ReplicationTask>, PersistenceError> {
        Ok(vec![])
    }
    async fn complete_replication_task(&self, _: i32, _: i64) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_replication_dlq_size(
        &self,
        _shard_id: i32,
        _: String,
    ) -> Result<i64, PersistenceError> {
        #[cfg(test)]
        self.inner
            .lock()
            .unwrap()
            .dlq_calls
            .push(("size", _shard_id));
        Ok(0)
    }
    async fn delete_replication_task_from_dlq(
        &self,
        _: i32,
        _: String,
        _: i64,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn put_replication_task_to_dlq(
        &self,
        _shard_id: i32,
        _: String,
        _: pc::ReplicationTask,
    ) -> Result<(), PersistenceError> {
        #[cfg(test)]
        self.inner
            .lock()
            .unwrap()
            .dlq_calls
            .push(("put", _shard_id));
        Ok(())
    }
    async fn get_replication_tasks_from_dlq(
        &self,
        _: String,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<Vec<pc::ReplicationTask>, PersistenceError> {
        Ok(vec![])
    }
    async fn range_delete_replication_tasks_from_dlq(
        &self,
        _: String,
        _: i64,
        _: i32,
    ) -> Result<u64, PersistenceError> {
        Ok(0)
    }
    async fn create_cross_cluster_tasks(
        &self,
        _: i32,
        _: Vec<pc::CrossClusterTask>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_cross_cluster_tasks(
        &self,
        _: i32,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<Vec<pc::CrossClusterTask>, PersistenceError> {
        Ok(vec![])
    }
    async fn complete_cross_cluster_task(&self, _: i32, _: i64) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn create_replication_tasks_from_dlq(
        &self,
        _: String,
        _: Vec<pc::ReplicationTask>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_history_tasks(
        &self,
        _: pc::TaskRange,
        _: pc::HistoryTaskCategory,
    ) -> Result<Vec<pc::Task>, PersistenceError> {
        Ok(vec![])
    }
    async fn complete_history_task(
        &self,
        _: i32,
        _: pc::HistoryTaskCategory,
        _: i64,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn range_complete_history_tasks(
        &self,
        _: pc::TaskRange,
        _: pc::HistoryTaskCategory,
    ) -> Result<u64, PersistenceError> {
        Ok(0)
    }
    async fn get_replication_dlq_page(
        &self,
        _: cadence_persistence::history_task_sql::ReplicationDlqQuery,
    ) -> Result<cadence_persistence::history_task_sql::ReplicationDlqPage, PersistenceError> {
        Err(PersistenceError::Internal("unsupported".into()))
    }
    async fn range_delete_replication_dlq_page(
        &self,
        _: i32,
        _: String,
        _: i64,
        _: i64,
        _: i32,
    ) -> Result<u64, PersistenceError> {
        Ok(0)
    }
    async fn get_history_task_page(
        &self,
        query: HistoryTaskQuery,
    ) -> Result<HistoryTaskPage, PersistenceError> {
        let inner = self.inner.lock().unwrap();
        let index = inner
            .queue_index
            .as_ref()
            .ok_or_else(|| PersistenceError::Internal("unsupported".into()))?;
        if query.shard_id != 0 {
            return Ok(HistoryTaskPage::default());
        }
        match query.category {
            TIMER_CATEGORY => return timer_page(&index.timer, &query),
            TRANSFER_CATEGORY => {}
            _ => return Err(PersistenceError::Internal("unsupported".into())),
        }
        let min = if query.next_page_token.is_empty() {
            query.min_task_id
        } else {
            decode_history_node_page_token(&query.next_page_token)
                .map_err(|error| PersistenceError::Internal(error.to_string()))?
        };
        if min >= query.max_task_id {
            return Ok(HistoryTaskPage::default());
        }
        let tasks: Vec<_> = index
            .transfer
            .range(min..query.max_task_id)
            .take(query.page_size.max(0) as usize)
            .map(|(_, task)| task.clone())
            .collect();
        let next_page_token = tasks
            .last()
            .map(|task| task.task_id + 1)
            .filter(|next| *next < query.max_task_id)
            .map(encode_history_node_page_token)
            .unwrap_or_default();
        Ok(HistoryTaskPage {
            tasks,
            next_page_token,
        })
    }
    async fn complete_history_task_batch(
        &self,
        _: i32,
        _: pc::HistoryTaskCategory,
        _: Vec<(i64, i64)>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn range_complete_history_task_page(
        &self,
        query: HistoryTaskQuery,
    ) -> Result<u64, PersistenceError> {
        let mut inner = self.inner.lock().unwrap();
        let Some(index) = &mut inner.queue_index else {
            return Ok(0);
        };
        if query.shard_id != 0 {
            return Ok(0);
        }
        let limit = usize::try_from(query.page_size)
            .ok()
            .filter(|limit| *limit > 0)
            .unwrap_or(usize::MAX);
        match query.category {
            TRANSFER_CATEGORY => Ok(complete_range(
                &mut index.transfer,
                query.min_task_id,
                query.max_task_id,
                limit,
            )),
            TIMER_CATEGORY => Ok(complete_range(
                &mut index.timer,
                (query.min_timestamp_unix_nanos, i64::MIN),
                (query.max_timestamp_unix_nanos, i64::MIN),
                limit,
            )),
            _ => Err(PersistenceError::Internal("unsupported".into())),
        }
    }
    async fn create_failover_markers_with_range(
        &self,
        _: i32,
        _: i64,
        _: Vec<pc::Task>,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn get_active_cluster_selection_policy(
        &self,
        _: i32,
        _: String,
        _: String,
        _: String,
    ) -> Result<Option<pc::DataBlob>, PersistenceError> {
        Ok(None)
    }
    async fn delete_active_cluster_selection_policy(
        &self,
        _: i32,
        _: String,
        _: String,
        _: String,
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
}

#[async_trait]
impl RowShardStore for MemExecutions {
    async fn create_shard(&self, row: ShardRow) -> Result<(), HistoryPersistenceError> {
        let mut inner = self.inner.lock().unwrap();
        if row.shard_id != 0 {
            return Err(HistoryPersistenceError::Internal(format!(
                "shard {} is outside the single-shard fixture",
                row.shard_id
            )));
        }
        if inner.shard_row.is_some() {
            return Err(HistoryPersistenceError::AlreadyExists(format!(
                "shard {} already exists",
                row.shard_id
            )));
        }
        inner.shard_row = Some(row);
        Ok(())
    }

    async fn get_shard(&self, shard_id: i32) -> Result<ShardRow, HistoryPersistenceError> {
        self.inner
            .lock()
            .unwrap()
            .shard_row
            .as_ref()
            .filter(|row| row.shard_id == shard_id)
            .cloned()
            .ok_or_else(|| {
                HistoryPersistenceError::EntityNotExists(format!("shard {shard_id} does not exist"))
            })
    }

    async fn update_shard(
        &self,
        row: ShardRow,
        previous_range_id: i64,
    ) -> Result<(), HistoryPersistenceError> {
        let mut inner = self.inner.lock().unwrap();
        let current = inner
            .shard_row
            .as_mut()
            .filter(|current| current.shard_id == row.shard_id)
            .ok_or_else(|| {
                HistoryPersistenceError::Internal(format!("shard {} does not exist", row.shard_id))
            })?;
        if current.range_id != previous_range_id {
            return Err(HistoryPersistenceError::ShardOwnershipLost {
                shard_id: row.shard_id,
                previous_range_id,
                current_range_id: current.range_id,
            });
        }
        *current = row;
        Ok(())
    }
}
