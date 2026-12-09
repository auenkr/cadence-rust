//! MongoDB workflow executions, current-run pointers, and mutable state.
//! All changes made by one History write share a shard-fenced transaction.

use std::collections::{BTreeMap, BTreeSet};

use mongodb::{
    bson::{doc, Binary, DateTime, Document},
    error::{Error as DriverError, ErrorKind},
    options::IndexOptions,
    sync::{Client, ClientSession, Collection},
    IndexModel,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    binary, blocking, history_driver_error, is_duplicate_key, transaction, unique_index, MongoDb,
    MongoHistoryTaskStore, MongoShardStore,
};
use crate::{
    history_contract::*,
    history_sql::{ExecutionRow, WorkflowKey},
    matching_postgres::outside_runtime,
    sql_execution_store::{
        decode_execution_info, snapshot_to_execution_row, validate_create_transition,
    },
    sql_workflow_store::{validate_conflict, validate_update},
    sqlblobs::Encoding,
};

const EXECUTIONS: &str = "workflow_executions";
const CURRENT: &str = "current_workflow_executions";
const REQUEST_TTL_MILLIS: i64 = 10_800_000;

#[derive(Serialize, Deserialize)]
struct ExecutionCursor {
    domain_id: [u8; 16],
    workflow_id: String,
    run_id: Option<[u8; 16]>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Run {
    #[serde(rename = "_id")]
    id: Document,
    next_event_id: i64,
    last_write_version: i64,
    data: Binary,
    data_encoding: String,
    #[serde(default)]
    policy_stored_separately: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct CurrentRun {
    #[serde(rename = "_id")]
    id: Document,
    run_id: String,
    create_request_id: String,
    state: i32,
    close_status: i32,
    start_version: i64,
    last_write_version: i64,
}

impl CurrentRun {
    fn new(shard_id: i32, snapshot: &WorkflowSnapshot) -> Result<Self, PersistenceError> {
        let info = &snapshot.execution_info;
        Ok(Self {
            id: workflow_id(shard_id, &info.domain_id, &info.workflow_id)?,
            run_id: parse_id(&info.run_id)?.to_string(),
            create_request_id: info.create_request_id.clone(),
            state: info.state,
            close_status: info.close_status,
            start_version: snapshot.start_version,
            last_write_version: snapshot.last_write_version,
        })
    }

    fn into_current(self) -> CurrentExecution {
        CurrentExecution {
            run_id: self.run_id,
            create_request_id: self.create_request_id,
            state: self.state,
            close_status: self.close_status,
            start_version: self.start_version,
            last_write_version: self.last_write_version,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Blob {
    data: Binary,
    encoding: String,
}

impl From<&DataBlob> for Blob {
    fn from(blob: &DataBlob) -> Self {
        Self {
            data: binary(blob.data.clone()),
            encoding: blob.encoding.clone(),
        }
    }
}

impl From<Blob> for DataBlob {
    fn from(blob: Blob) -> Self {
        Self {
            data: blob.data.bytes,
            encoding: blob.encoding,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data")]
enum StateEntry {
    Activity(i64, Blob),
    Heartbeat(i64, Binary, i64),
    Timer(String, Blob),
    WorkflowTimer(i64, i64),
    Child(i64, Blob),
    Cancel(i64, Blob),
    Signal(i64, Blob),
    Semaphore(i64, i64, String, String, i32, i64),
    SignalRequested(String),
    Buffered(Blob),
}

impl StateEntry {
    fn restore(self, state: &mut WorkflowSnapshot) {
        match self {
            Self::Activity(key, value) => state.activity_infos.push(KeyedBlob {
                key,
                value: value.into(),
            }),
            Self::Heartbeat(key, details, updated_time_unix_nanos) => {
                state.activity_heartbeats.insert(
                    key,
                    ActivityHeartbeat {
                        details: details.bytes,
                        updated_time_unix_nanos,
                    },
                );
            }
            Self::Timer(key, value) => state.timer_infos.push(KeyedBlob {
                key,
                value: value.into(),
            }),
            Self::WorkflowTimer(task_id, version) => state
                .workflow_timer_tasks
                .push(HistoryTaskKey { task_id, version }),
            Self::Child(key, value) => state.child_execution_infos.push(KeyedBlob {
                key,
                value: value.into(),
            }),
            Self::Cancel(key, value) => state.request_cancel_infos.push(KeyedBlob {
                key,
                value: value.into(),
            }),
            Self::Signal(key, value) => state.signal_infos.push(KeyedBlob {
                key,
                value: value.into(),
            }),
            Self::Semaphore(
                initiated_id,
                version,
                semaphore_name,
                owner_id,
                token_id,
                acquire_deadline_unix_nanos,
            ) => {
                state.semaphore_infos.push(SemaphoreInfoRecord {
                    initiated_id,
                    version,
                    semaphore_name,
                    owner_id,
                    token_id,
                    acquire_deadline_unix_nanos,
                });
            }
            Self::SignalRequested(id) => state.signal_requested_ids.push(id),
            Self::Buffered(blob) => state.buffered_events.push(blob.into()),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct StateRow {
    run: Document,
    position: i64,
    entry: StateEntry,
}

#[derive(Clone, Serialize, Deserialize)]
struct RequestRow {
    #[serde(rename = "_id")]
    id: Document,
    run_id: String,
    expires_at: DateTime,
}

#[derive(Clone, Serialize, Deserialize)]
struct PolicyRow {
    #[serde(rename = "_id")]
    id: Document,
    policy: Blob,
}

#[derive(Clone)]
pub struct MongoWorkflowStore {
    client: Client,
    executions: Collection<Run>,
    current: Collection<CurrentRun>,
    state: Collection<StateRow>,
    requests: Collection<RequestRow>,
    policies: Collection<PolicyRow>,
    shards: MongoShardStore,
    pub(super) tasks: MongoHistoryTaskStore,
    encoding: Encoding,
}

impl MongoWorkflowStore {
    pub fn open(db: &MongoDb, encoding: Encoding) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            executions: db.database.collection(EXECUTIONS),
            current: db.database.collection(CURRENT),
            state: db.database.collection("workflow_execution_state"),
            requests: db.database.collection("workflow_requests"),
            policies: db.database.collection("active_cluster_selection_policies"),
            shards: MongoShardStore::new(db),
            tasks: MongoHistoryTaskStore::open(db)?,
            encoding,
        };
        outside_runtime(|| -> anyhow::Result<()> {
            for name in [EXECUTIONS, CURRENT, store.policies.name()] {
                match db.database.create_collection(name).run() {
                    Ok(()) => (),
                    Err(error) if matches!(error.kind.as_ref(), ErrorKind::Command(command) if command.code == 48) =>
                        {}
                    Err(error) => return Err(error.into()),
                }
            }
            store
                .executions
                .create_index(execution_page_index(true))
                .run()?;
            store
                .current
                .create_index(execution_page_index(false))
                .run()?;
            store
                .state
                .create_index(unique_index(
                    "workflow_state_position",
                    doc! { "run": 1, "position": 1 },
                ))
                .run()?;
            store
                .requests
                .create_index(
                    IndexModel::builder()
                        .keys(doc! { "expires_at": 1 })
                        .options(
                            IndexOptions::builder()
                                .name("workflow_request_expiry".to_owned())
                                .expire_after(std::time::Duration::ZERO)
                                .build(),
                        )
                        .build(),
                )
                .run()?;
            Ok(())
        })?;
        Ok(store)
    }

    pub async fn create_workflow_execution(
        &self,
        request: CreateWorkflowExecutionRequest,
    ) -> Result<CurrentExecution, PersistenceError> {
        let snapshot = &request.new_workflow_snapshot;
        let info = &snapshot.execution_info;
        check_workflow_state(info.state)?;
        let invalid = match request.mode {
            CreateWorkflowMode::Zombie => matches!(info.state, 0..=2),
            _ => matches!(info.state, 2 | 3),
        };
        if invalid {
            return Err(PersistenceError::Internal(format!(
                "Invalid workflow create mode {}, state: {}",
                request.mode as i32, info.state,
            )));
        }
        let current_row = CurrentRun::new(request.shard_id, snapshot)?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .shards
                        .lock_range(request.shard_id, request.range_id, session)?;
                    store.write_requests(
                        request.shard_id,
                        &request.new_workflow_snapshot.execution_info,
                        &request.new_workflow_snapshot.workflow_requests,
                        request.workflow_request_mode,
                        request.current_timestamp_unix_nanos,
                        session,
                    )?;
                    let existing = store.read_current(&current_row.id, session)?;
                    let make_current = validate_create_transition(
                        request.mode,
                        &request.new_workflow_snapshot.execution_info,
                        &request.previous_run_id,
                        request.previous_last_write_version,
                        existing.as_ref(),
                    )
                    .map_err(DriverError::custom)?;
                    store.write_snapshot(
                        request.shard_id,
                        &request.new_workflow_snapshot,
                        true,
                        session,
                    )?;
                    if make_current {
                        store.write_current(&current_row, session)?;
                    }
                    Ok(current_row.clone().into_current())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn get_workflow_execution(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<WorkflowSnapshot, PersistenceError> {
        let key = parse_workflow_key(shard_id, domain_id, workflow_id, run_id)?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| store.read_snapshot(&key, session))
                    .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn get_current_execution(
        &self,
        shard_id: i32,
        domain: &str,
        workflow: &str,
    ) -> Result<CurrentExecution, PersistenceError> {
        let domain = domain.to_owned();
        let workflow = workflow.to_owned();
        let store = self.clone();
        blocking(
            move || {
                store
                    .select_current(shard_id, &domain, &workflow)?
                    .ok_or_else(|| {
                        PersistenceError::EntityNotExists("current execution not found".into())
                    })
            },
            internal,
        )
        .await
    }

    pub async fn is_workflow_execution_exists(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<bool, PersistenceError> {
        let id = run_id_doc(&parse_workflow_key(
            shard_id,
            domain_id,
            workflow_id,
            run_id,
        )?);
        let executions = self.executions.clone_with_type::<Document>();
        blocking(
            move || {
                executions
                    .find_one(doc! { "_id": id })
                    .projection(doc! { "_id": 1 })
                    .run()
                    .map(|result| result.is_some())
                    .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn select_workflow_timer_tasks(
        &self,
        request: SelectWorkflowTimerTasksRequest,
    ) -> Result<Vec<HistoryTaskKey>, PersistenceError> {
        let id = run_id_doc(&parse_workflow_key(
            request.shard_id,
            &request.domain_id,
            &request.workflow_id,
            &request.run_id,
        )?);
        let state = self.state.clone();
        blocking(
            move || {
                let filter = doc! { "run": id, "entry.kind": "WorkflowTimer" };
                let mut timers = WorkflowSnapshot::default();
                for row in state
                    .find(filter)
                    .sort(doc! { "position": 1 })
                    .run()
                    .map_err(history_driver_error)?
                {
                    row.map_err(history_driver_error)?
                        .entry
                        .restore(&mut timers);
                }
                Ok(timers.workflow_timer_tasks)
            },
            internal,
        )
        .await
    }

    pub async fn list_concrete_executions(
        &self,
        filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        if filter.page_size <= 0 {
            return Ok(ExecutionPage::default());
        }
        let sort = execution_page_columns(true);
        let query = execution_page_query(&filter, true)?;
        let executions = self.executions.clone();
        blocking(
            move || {
                let mut rows = executions
                    .find(query)
                    .sort(sort)
                    .limit(i64::from(filter.page_size) + 1)
                    .run()
                    .map_err(history_driver_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(history_driver_error)?;
                let next_page_token = advance_execution_page(&mut rows, filter.page_size, |row| {
                    execution_cursor(&row.id, true)
                })?;
                let executions = rows
                    .into_iter()
                    .map(|row| {
                        let cursor = execution_cursor(&row.id, true)?;
                        let key = WorkflowKey {
                            shard_id: filter.shard_id,
                            domain_id: cursor.domain_id,
                            workflow_id: cursor.workflow_id,
                            run_id: cursor
                                .run_id
                                .expect("concrete execution key includes run ID"),
                        };
                        decode_run(row, key)
                    })
                    .collect::<Result<_, _>>()?;
                Ok(ExecutionPage {
                    executions,
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }

    pub async fn list_current_executions(
        &self,
        filter: ExecutionListFilter,
    ) -> Result<ExecutionPage, PersistenceError> {
        if filter.page_size <= 0 {
            return Ok(ExecutionPage::default());
        }
        let sort = execution_page_columns(false);
        let query = execution_page_query(&filter, false)?;
        let current = self.current.clone();
        blocking(
            move || {
                let mut rows = current
                    .find(query)
                    .sort(sort)
                    .limit(i64::from(filter.page_size) + 1)
                    .run()
                    .map_err(history_driver_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(history_driver_error)?;
                let next_page_token = advance_execution_page(&mut rows, filter.page_size, |row| {
                    execution_cursor(&row.id, false)
                })?;
                let executions = rows
                    .into_iter()
                    .map(|row| {
                        let cursor = execution_cursor(&row.id, false)?;
                        Ok(WorkflowSnapshot {
                            execution_info: WorkflowExecutionInfo {
                                domain_id: Uuid::from_bytes(cursor.domain_id).to_string(),
                                workflow_id: cursor.workflow_id,
                                run_id: row.run_id,
                                create_request_id: row.create_request_id,
                                state: row.state,
                                close_status: row.close_status,
                                last_write_version: row.last_write_version,
                                ..Default::default()
                            },
                            start_version: row.start_version,
                            last_write_version: row.last_write_version,
                            ..Default::default()
                        })
                    })
                    .collect::<Result<_, PersistenceError>>()?;
                Ok(ExecutionPage {
                    executions,
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }

    pub(super) fn select_current(
        &self,
        shard_id: i32,
        domain: &str,
        workflow: &str,
    ) -> Result<Option<CurrentExecution>, PersistenceError> {
        let id = workflow_id(shard_id, domain, workflow)?;
        self.current
            .find_one(doc! { "_id": id })
            .run()
            .map(|row| row.map(CurrentRun::into_current))
            .map_err(history_driver_error)
    }

    pub(super) fn select_policy(
        &self,
        key: WorkflowKey,
    ) -> Result<Option<DataBlob>, PersistenceError> {
        let id = run_id_doc(&key);
        transaction(&self.client, |session| {
            if let Some(row) = self
                .policies
                .find_one(doc! { "_id": &id })
                .session(&mut *session)
                .run()?
            {
                return Ok(Some(row.policy.into()));
            }
            let row = self
                .executions
                .find_one(doc! { "_id": &id })
                .session(session)
                .run()?;
            let Some(row) = row.filter(|row| !row.policy_stored_separately) else {
                return Ok(None);
            };
            Ok(decode_run(row, key.clone())
                .map_err(DriverError::custom)?
                .execution_info
                .active_cluster_selection_policy)
        })
        .map_err(history_driver_error)
    }

    pub async fn get_active_cluster_selection_policy(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<Option<DataBlob>, PersistenceError> {
        let key = parse_workflow_key(shard_id, domain_id, workflow_id, run_id)?;
        let store = self.clone();
        blocking(move || store.select_policy(key), internal).await
    }

    pub async fn delete_active_cluster_selection_policy(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<(), PersistenceError> {
        let id = run_id_doc(&parse_workflow_key(
            shard_id,
            domain_id,
            workflow_id,
            run_id,
        )?);
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .executions
                        .update_one(
                            doc! { "_id": &id },
                            doc! { "$set": { "policy_stored_separately": true } },
                        )
                        .session(&mut *session)
                        .run()?;
                    store
                        .policies
                        .delete_one(doc! { "_id": &id })
                        .session(session)
                        .run()?;
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn update_workflow_execution(
        &self,
        request: UpdateWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        validate_update(&request)?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .shards
                        .lock_range(request.shard_id, request.range_id, session)?;
                    let mutation = &request.update_workflow_mutation;
                    if request.mode != UpdateWorkflowMode::IgnoreCurrent {
                        store.assert_current(
                            request.shard_id,
                            &mutation.execution_info,
                            &mutation.execution_info.run_id,
                            request.mode == UpdateWorkflowMode::BypassCurrent,
                            session,
                        )?;
                    }
                    let latest = store.apply_mutation(
                        request.shard_id,
                        mutation,
                        request.workflow_request_mode,
                        request.current_timestamp_unix_nanos,
                        session,
                    )?;
                    if let Some(new) = &request.new_workflow_snapshot {
                        store.write_requests(
                            request.shard_id,
                            &new.execution_info,
                            &new.workflow_requests,
                            request.workflow_request_mode,
                            request.current_timestamp_unix_nanos,
                            session,
                        )?;
                        store.write_snapshot(request.shard_id, new, true, session)?;
                    }
                    if request.mode == UpdateWorkflowMode::UpdateCurrent {
                        let target = request.new_workflow_snapshot.as_ref().unwrap_or(&latest);
                        if target.execution_info.domain_id != mutation.execution_info.domain_id {
                            return Err(DriverError::custom(PersistenceError::Internal(
                                "UpdateWorkflowExecution: cannot continue as new to another domain"
                                    .into(),
                            )));
                        }
                        store.write_current(
                            &CurrentRun::new(request.shard_id, target)
                                .map_err(DriverError::custom)?,
                            session,
                        )?;
                    }
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn conflict_resolve_workflow_execution(
        &self,
        request: ConflictResolveWorkflowExecutionRequest,
    ) -> Result<(), PersistenceError> {
        validate_conflict(&request)?;
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .shards
                        .lock_range(request.shard_id, request.range_id, session)?;
                    let reset = &request.reset_workflow_snapshot;
                    let previous = request
                        .current_workflow_mutation
                        .as_ref()
                        .map_or(&reset.execution_info.run_id, |mutation| {
                            &mutation.execution_info.run_id
                        });
                    store.assert_current(
                        request.shard_id,
                        &reset.execution_info,
                        previous,
                        request.mode == ConflictResolveWorkflowMode::BypassCurrent,
                        session,
                    )?;
                    store.write_requests(
                        request.shard_id,
                        &reset.execution_info,
                        &reset.workflow_requests,
                        request.workflow_request_mode,
                        request.current_timestamp_unix_nanos,
                        session,
                    )?;
                    store.write_snapshot(request.shard_id, reset, false, session)?;
                    if let Some(current) = &request.current_workflow_mutation {
                        store.apply_mutation(
                            request.shard_id,
                            current,
                            request.workflow_request_mode,
                            request.current_timestamp_unix_nanos,
                            session,
                        )?;
                    }
                    if let Some(new) = &request.new_workflow_snapshot {
                        store.write_requests(
                            request.shard_id,
                            &new.execution_info,
                            &new.workflow_requests,
                            request.workflow_request_mode,
                            request.current_timestamp_unix_nanos,
                            session,
                        )?;
                        store.write_snapshot(request.shard_id, new, true, session)?;
                    }
                    if request.mode == ConflictResolveWorkflowMode::UpdateCurrent {
                        let target = request.new_workflow_snapshot.as_ref().unwrap_or(reset);
                        store.write_current(
                            &CurrentRun::new(request.shard_id, target)
                                .map_err(DriverError::custom)?,
                            session,
                        )?;
                    }
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn delete_workflow_execution(
        &self,
        shard_id: i32,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<(), PersistenceError> {
        let id = run_id_doc(&parse_workflow_key(
            shard_id,
            domain_id,
            workflow_id,
            run_id,
        )?);
        let store = self.clone();
        blocking(
            move || {
                transaction(&store.client, |session| {
                    store
                        .executions
                        .delete_one(doc! { "_id": &id })
                        .session(&mut *session)
                        .run()?;
                    store
                        .state
                        .delete_many(doc! { "run": &id })
                        .session(session)
                        .run()?;
                    Ok(())
                })
                .map_err(history_driver_error)
            },
            internal,
        )
        .await
    }

    pub async fn delete_current_workflow_execution(
        &self,
        shard_id: i32,
        domain: &str,
        workflow: &str,
        run_id: &str,
    ) -> Result<(), PersistenceError> {
        let id = workflow_id(shard_id, domain, workflow)?;
        let run_id = parse_id(run_id)?.to_string();
        let current = self.current.clone();
        blocking(
            move || {
                current
                    .delete_one(doc! { "_id": id, "run_id": run_id })
                    .run()
                    .map_err(history_driver_error)?;
                Ok(())
            },
            internal,
        )
        .await
    }

    fn read_current(
        &self,
        id: &Document,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<Option<CurrentExecution>> {
        self.current
            .find_one(doc! { "_id": id })
            .session(session)
            .run()
            .map(|row| row.map(CurrentRun::into_current))
    }

    fn write_current(
        &self,
        row: &CurrentRun,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<()> {
        self.current
            .replace_one(doc! { "_id": &row.id }, row)
            .upsert(true)
            .session(session)
            .run()?;
        Ok(())
    }

    fn assert_current(
        &self,
        shard_id: i32,
        info: &WorkflowExecutionInfo,
        expected: &str,
        bypass: bool,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<()> {
        let key = workflow_id(shard_id, &info.domain_id, &info.workflow_id)
            .map_err(DriverError::custom)?;
        let current = self.read_current(&key, session)?;
        let expected = parse_id(expected).map_err(DriverError::custom)?.to_string();
        if bypass {
            if current.is_some_and(|row| row.run_id == expected) {
                return Err(DriverError::custom(PersistenceError::ConditionFailed(
                    format!(
                    "assertRunIDMismatch failed. Current run ID was {expected}, input {expected}",
                ),
                )));
            }
            return Ok(());
        }
        let Some(current) = current else {
            return Err(DriverError::custom(PersistenceError::EntityNotExists(
                "Unable to load current record.".into(),
            )));
        };
        if current.run_id != expected {
            return Err(DriverError::custom(PersistenceError::ConditionFailed(format!(
                "assertRunIDAndUpdateCurrentExecution failed. Current run ID was {}, expected {expected}", current.run_id,
            ))));
        }
        Ok(())
    }

    fn write_requests(
        &self,
        shard_id: i32,
        info: &WorkflowExecutionInfo,
        requests: &[WorkflowRequest],
        mode: WorkflowRequestMode,
        now_nanos: i64,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<()> {
        if requests.is_empty() {
            return Ok(());
        }
        let now = if now_nanos == 0 {
            DateTime::now().timestamp_millis()
        } else {
            now_nanos.div_euclid(1_000_000)
        };
        let expires_at = DateTime::from_millis(now.saturating_add(REQUEST_TTL_MILLIS));
        let workflow = workflow_id(shard_id, &info.domain_id, &info.workflow_id)
            .map_err(DriverError::custom)?;
        let run_id = parse_id(&info.run_id)
            .map_err(DriverError::custom)?
            .to_string();
        for request in requests {
            if !(0..=3).contains(&request.request_type) {
                return Err(DriverError::custom(
                    PersistenceError::InvalidPersistenceRequest(format!(
                        "unknown workflow request type {}",
                        request.request_type,
                    )),
                ));
            }
            let request_id = parse_id(&request.request_id).map_err(DriverError::custom)?;
            let id = doc! {
                "workflow": &workflow, "request_id": binary(request_id.as_bytes().to_vec()),
                "request_type": request.request_type,
            };
            if mode == WorkflowRequestMode::New {
                let current = self
                    .requests
                    .find_one(doc! { "_id": &id })
                    .session(&mut *session)
                    .run()?;
                if let Some(current) = current.filter(|row| row.expires_at.timestamp_millis() > now)
                {
                    return Err(DriverError::custom(PersistenceError::DuplicateRequest {
                        request_type: request.request_type,
                        run_id: current.run_id,
                    }));
                }
            }
            let row = RequestRow {
                id: id.clone(),
                run_id: run_id.clone(),
                expires_at,
            };
            self.requests
                .replace_one(doc! { "_id": id }, row)
                .upsert(true)
                .session(&mut *session)
                .run()?;
        }
        Ok(())
    }

    fn read_snapshot(
        &self,
        key: &WorkflowKey,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<WorkflowSnapshot> {
        let id = run_id_doc(key);
        let row = self
            .executions
            .find_one(doc! { "_id": &id })
            .session(&mut *session)
            .run()?
            .ok_or_else(|| {
                DriverError::custom(PersistenceError::EntityNotExists(
                    "execution not found".into(),
                ))
            })?;
        let mut snapshot = decode_run(row, key.clone()).map_err(DriverError::custom)?;
        let mut cursor = self
            .state
            .find(doc! { "run": &id })
            .sort(doc! { "position": 1 })
            .session(&mut *session)
            .run()?;
        for row in cursor.iter(session) {
            row?.entry.restore(&mut snapshot);
        }
        Ok(snapshot)
    }

    fn write_snapshot(
        &self,
        shard_id: i32,
        snapshot: &WorkflowSnapshot,
        insert: bool,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<()> {
        let info = &snapshot.execution_info;
        validate_workflow_state_close(info, insert).map_err(DriverError::custom)?;
        let row = snapshot_to_execution_row(snapshot, shard_id, self.encoding)
            .map_err(DriverError::custom)?;
        let run = Run {
            id: run_id_doc(&row.key),
            next_event_id: row.next_event_id,
            last_write_version: row.last_write_version,
            data: binary(row.data),
            data_encoding: row.data_encoding,
            policy_stored_separately: true,
        };
        if insert {
            match self
                .executions
                .insert_one(&run)
                .session(&mut *session)
                .run()
            {
                Ok(_) => (),
                Err(error) if is_duplicate_key(&error) => {
                    return Err(DriverError::custom(
                        PersistenceError::WorkflowAlreadyStarted {
                            message: format!(
                                "Workflow execution already running. WorkflowId: {}",
                                info.workflow_id
                            ),
                            start_request_id: info.create_request_id.clone(),
                            run_id: info.run_id.clone(),
                            state: info.state,
                            close_status: info.close_status,
                            last_write_version: snapshot.last_write_version,
                        },
                    ));
                }
                Err(error) => return Err(error),
            }
            if let Some(policy) = &info.active_cluster_selection_policy {
                self.policies
                    .insert_one(PolicyRow {
                        id: run.id.clone(),
                        policy: policy.into(),
                    })
                    .session(&mut *session)
                    .run()?;
            }
        } else {
            let updated = self
                .executions
                .update_one(
                    doc! { "_id": &run.id, "next_event_id": snapshot.condition },
                    doc! { "$set": {
                        "next_event_id": run.next_event_id,
                        "last_write_version": run.last_write_version,
                        "data": &run.data,
                        "data_encoding": &run.data_encoding,
                    } },
                )
                .session(&mut *session)
                .run()?;
            if updated.matched_count == 0 {
                let found = self
                    .executions
                    .find_one(doc! { "_id": &run.id })
                    .session(&mut *session)
                    .run()?;
                return Err(DriverError::custom(match found {
                    Some(found) => PersistenceError::ConditionFailed(format!(
                        "NextEventID condition failed. Expected: {}, Actual: {}",
                        snapshot.condition, found.next_event_id,
                    )),
                    None => PersistenceError::EntityNotExists("execution not found".into()),
                }));
            }
        }
        self.tasks
            .write_tasks(shard_id, &snapshot.tasks_by_category, session)?;
        let state = state_entries(snapshot);
        let len = state.len() as i64;
        for (position, entry) in (0_i64..).zip(state) {
            let row = StateRow {
                run: run.id.clone(),
                position,
                entry,
            };
            self.state
                .replace_one(doc! { "run": &run.id, "position": position }, row)
                .upsert(true)
                .session(&mut *session)
                .run()?;
        }
        if !insert {
            self.state
                .delete_many(doc! { "run": &run.id, "position": { "$gte": len } })
                .session(session)
                .run()?;
        }
        Ok(())
    }

    fn apply_mutation(
        &self,
        shard_id: i32,
        mutation: &WorkflowMutation,
        request_mode: WorkflowRequestMode,
        now: i64,
        session: &mut ClientSession,
    ) -> mongodb::error::Result<WorkflowSnapshot> {
        let info = &mutation.execution_info;
        let key = parse_workflow_key(shard_id, &info.domain_id, &info.workflow_id, &info.run_id)
            .map_err(DriverError::custom)?;
        let mut snapshot = self.read_snapshot(&key, session)?;
        self.write_requests(
            shard_id,
            info,
            &mutation.workflow_requests,
            request_mode,
            now,
            session,
        )?;
        merge_mutation(&mut snapshot, mutation);
        self.write_snapshot(shard_id, &snapshot, false, session)?;
        Ok(snapshot)
    }
}

fn decode_run(row: Run, key: WorkflowKey) -> Result<WorkflowSnapshot, PersistenceError> {
    let last_write_version = row.last_write_version;
    let (execution_info, start_version, version_histories, checksum) =
        decode_execution_info(&ExecutionRow {
            key,
            next_event_id: row.next_event_id,
            last_write_version,
            data: row.data.bytes,
            data_encoding: row.data_encoding,
        })?;
    Ok(WorkflowSnapshot {
        execution_info,
        start_version,
        version_histories,
        checksum,
        last_write_version,
        ..Default::default()
    })
}

fn execution_page_columns(concrete: bool) -> Document {
    let mut columns = doc! { "_id.shard_id": 1, "_id.domain_id": 1, "_id.workflow_id": 1 };
    if concrete {
        columns.insert("_id.run_id", 1);
    }
    columns
}

fn execution_page_index(concrete: bool) -> IndexModel {
    IndexModel::builder()
        .keys(execution_page_columns(concrete))
        .options(
            IndexOptions::builder()
                .name("execution_page".to_owned())
                .build(),
        )
        .build()
}

fn execution_page_query(
    filter: &ExecutionListFilter,
    concrete: bool,
) -> Result<Document, PersistenceError> {
    let mut query = doc! { "_id.shard_id": filter.shard_id };
    if !filter.domain_id.is_empty() {
        query.insert(
            "_id.domain_id",
            binary(parse_id(&filter.domain_id)?.as_bytes().to_vec()),
        );
    }
    if let Some(workflow) = &filter.workflow_id {
        query.insert("_id.workflow_id", workflow);
    }
    if !filter.next_page_token.is_empty() {
        let cursor: ExecutionCursor = serde_json::from_slice(&filter.next_page_token)
            .map_err(|error| PersistenceError::InvalidPersistenceRequest(error.to_string()))?;
        if cursor.run_id.is_some() != concrete {
            return Err(PersistenceError::InvalidPersistenceRequest(
                "invalid execution page cursor".into(),
            ));
        }
        let domain = binary(cursor.domain_id.to_vec());
        let mut after = vec![
            doc! { "_id.domain_id": { "$gt": &domain } },
            doc! { "_id.domain_id": &domain, "_id.workflow_id": { "$gt": &cursor.workflow_id } },
        ];
        if let Some(run_id) = cursor.run_id {
            after.push(
                doc! { "_id.domain_id": domain, "_id.workflow_id": cursor.workflow_id,
                "_id.run_id": { "$gt": binary(run_id.to_vec()) } },
            );
        }
        query.insert("$or", after);
    }
    Ok(query)
}

fn execution_cursor(id: &Document, concrete: bool) -> Result<ExecutionCursor, PersistenceError> {
    let uuid = |key| {
        id.get_binary_generic(key)
            .map_err(internal)?
            .as_slice()
            .try_into()
            .map_err(internal)
    };
    Ok(ExecutionCursor {
        domain_id: uuid("domain_id")?,
        workflow_id: id.get_str("workflow_id").map_err(internal)?.to_owned(),
        run_id: if concrete {
            Some(uuid("run_id")?)
        } else {
            None
        },
    })
}

fn advance_execution_page<T>(
    rows: &mut Vec<T>,
    page_size: i32,
    cursor: impl FnOnce(&T) -> Result<ExecutionCursor, PersistenceError>,
) -> Result<Vec<u8>, PersistenceError> {
    if rows.len() <= page_size as usize {
        return Ok(Vec::new());
    }
    rows.pop();
    serde_json::to_vec(&cursor(&rows[rows.len() - 1])?).map_err(internal)
}

fn parse_id(id: &str) -> Result<Uuid, PersistenceError> {
    Uuid::parse_str(id)
        .map_err(|error| PersistenceError::InvalidArgument(format!("invalid UUID {id:?}: {error}")))
}

fn workflow_id(shard_id: i32, domain: &str, workflow: &str) -> Result<Document, PersistenceError> {
    Ok(
        doc! { "shard_id": shard_id, "domain_id": binary(parse_id(domain)?.as_bytes().to_vec()), "workflow_id": workflow },
    )
}

fn parse_workflow_key(
    shard_id: i32,
    domain_id: &str,
    workflow_id: &str,
    run_id: &str,
) -> Result<WorkflowKey, PersistenceError> {
    Ok(WorkflowKey {
        shard_id,
        domain_id: *parse_id(domain_id)?.as_bytes(),
        workflow_id: workflow_id.into(),
        run_id: *parse_id(run_id)?.as_bytes(),
    })
}

fn run_id_doc(key: &WorkflowKey) -> Document {
    doc! {
        "shard_id": key.shard_id, "domain_id": binary(key.domain_id.to_vec()),
        "workflow_id": &key.workflow_id, "run_id": binary(key.run_id.to_vec()),
    }
}

fn state_entries(snapshot: &WorkflowSnapshot) -> Vec<StateEntry> {
    let mut out = Vec::new();
    out.extend(
        snapshot
            .activity_infos
            .iter()
            .map(|item| StateEntry::Activity(item.key, (&item.value).into())),
    );
    out.extend(snapshot.activity_heartbeats.iter().map(|(key, heartbeat)| {
        StateEntry::Heartbeat(
            *key,
            binary(heartbeat.details.clone()),
            heartbeat.updated_time_unix_nanos,
        )
    }));
    out.extend(
        snapshot
            .timer_infos
            .iter()
            .map(|item| StateEntry::Timer(item.key.clone(), (&item.value).into())),
    );
    out.extend(
        snapshot
            .workflow_timer_tasks
            .iter()
            .map(|item| StateEntry::WorkflowTimer(item.task_id, item.version)),
    );
    out.extend(
        snapshot
            .child_execution_infos
            .iter()
            .map(|item| StateEntry::Child(item.key, (&item.value).into())),
    );
    out.extend(
        snapshot
            .request_cancel_infos
            .iter()
            .map(|item| StateEntry::Cancel(item.key, (&item.value).into())),
    );
    out.extend(
        snapshot
            .signal_infos
            .iter()
            .map(|item| StateEntry::Signal(item.key, (&item.value).into())),
    );
    out.extend(snapshot.semaphore_infos.iter().map(|item| {
        StateEntry::Semaphore(
            item.initiated_id,
            item.version,
            item.semaphore_name.clone(),
            item.owner_id.clone(),
            item.token_id,
            item.acquire_deadline_unix_nanos,
        )
    }));
    out.extend(
        snapshot
            .signal_requested_ids
            .iter()
            .cloned()
            .map(StateEntry::SignalRequested),
    );
    out.extend(
        snapshot
            .buffered_events
            .iter()
            .map(|item| StateEntry::Buffered(item.into())),
    );
    out
}

fn merge_map<K: Clone + Ord>(
    existing: &mut Vec<KeyedBlob<K>>,
    additions: &[KeyedBlob<K>],
    deletions: &[K],
) {
    let mut values: BTreeMap<_, _> = existing
        .drain(..)
        .map(|item| (item.key.clone(), item))
        .collect();
    values.extend(
        additions
            .iter()
            .cloned()
            .map(|item| (item.key.clone(), item)),
    );
    for key in deletions {
        values.remove(key);
    }
    *existing = values.into_values().collect();
}

fn merge_mutation(snapshot: &mut WorkflowSnapshot, mutation: &WorkflowMutation) {
    snapshot.execution_info.clone_from(&mutation.execution_info);
    snapshot
        .version_histories
        .clone_from(&mutation.version_histories);
    snapshot.start_version = mutation.start_version;
    snapshot.last_write_version = mutation.last_write_version;
    snapshot.checksum.clone_from(&mutation.checksum);
    snapshot.condition = mutation.condition;
    snapshot
        .tasks_by_category
        .clone_from(&mutation.tasks_by_category);
    if mutation.rewrite_activity_infos.is_empty() {
        merge_map(
            &mut snapshot.activity_infos,
            &mutation.upsert_activity_infos,
            &mutation.delete_activity_infos,
        );
    } else {
        snapshot
            .activity_infos
            .clone_from(&mutation.rewrite_activity_infos);
        snapshot.activity_heartbeats.clear();
    }
    snapshot
        .activity_heartbeats
        .extend(mutation.activity_heartbeats.clone());
    let activity_keys: BTreeSet<_> = snapshot
        .activity_infos
        .iter()
        .map(|item| item.key)
        .collect();
    snapshot
        .activity_heartbeats
        .retain(|key, _| activity_keys.contains(key));
    if mutation.rewrite_timer_infos.is_empty() {
        merge_map(
            &mut snapshot.timer_infos,
            &mutation.upsert_timer_infos,
            &mutation.delete_timer_infos,
        );
    } else {
        snapshot
            .timer_infos
            .clone_from(&mutation.rewrite_timer_infos);
    }
    merge_map(
        &mut snapshot.child_execution_infos,
        &mutation.upsert_child_execution_infos,
        &mutation.delete_child_execution_infos,
    );
    merge_map(
        &mut snapshot.request_cancel_infos,
        &mutation.upsert_request_cancel_infos,
        &mutation.delete_request_cancel_infos,
    );
    merge_map(
        &mut snapshot.signal_infos,
        &mutation.upsert_signal_infos,
        &mutation.delete_signal_infos,
    );
    let mut semaphores: BTreeMap<_, _> = snapshot
        .semaphore_infos
        .drain(..)
        .map(|item| (item.initiated_id, item))
        .collect();
    semaphores.extend(
        mutation
            .upsert_semaphore_infos
            .iter()
            .cloned()
            .map(|item| (item.initiated_id, item)),
    );
    for id in &mutation.delete_semaphore_infos {
        semaphores.remove(id);
    }
    snapshot.semaphore_infos = semaphores.into_values().collect();
    let mut signalled: BTreeSet<_> = snapshot.signal_requested_ids.drain(..).collect();
    signalled.extend(mutation.upsert_signal_requested_ids.iter().cloned());
    for id in &mutation.delete_signal_requested_ids {
        signalled.remove(id);
    }
    snapshot.signal_requested_ids = signalled.into_iter().collect();
    for timer in &mutation.workflow_timer_tasks {
        if !snapshot.workflow_timer_tasks.contains(timer) {
            snapshot.workflow_timer_tasks.push(timer.clone());
        }
    }
    if mutation.clear_buffered_events {
        snapshot.buffered_events.clear();
    } else if let Some(events) = &mutation.new_buffered_events {
        snapshot.buffered_events.push(events.clone());
    }
}

fn internal(error: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Internal(error.to_string())
}
