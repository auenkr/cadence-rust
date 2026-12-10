//! Matching-, History-read- and task-list-backed operations of the production
//! `WorkflowBackend` (Go `WorkflowHandler` poll/respond/history paths).
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cadence_api::errors::{CadenceError, EntityNotExistsError};
use cadence_api::service_types as st;
use cadence_api::tasks as tk;
use cadence_api::types as ty;
use cadence_persistence::history_reader::{
    read_history_branch, HistoryNodeStore, HistoryReadError, ReadHistoryBranchRequest,
};
use cadence_thrift::value::{FromThrift, Struct, ToThrift, Value};

use crate::handler_workflow_history::{
    deserialize_history_token, serialize_history_token, validate_history_run_id,
    verify_history_is_complete, HistoryContinuationToken,
};
use crate::workflow_backend::{
    bad_request, domain_uuid, internal, to_json, typed, ProductionBackend,
};

const MATCHING_SERVICE: &str = "cadence-matching";
/// Go's matching client long-poll timeout headroom.
const POLL_TIMEOUT: Duration = Duration::from_secs(75);
const CANCEL_POLLS_TIMEOUT: Duration = Duration::from_secs(2);
const CANCEL_POLLS_CONCURRENCY: usize = 100;
/// Go `constants.GetHistoryMaxPageSize`.
const HISTORY_MAX_PAGE_SIZE: i32 = 1000;
const FIRST_EVENT_ID: i64 = 1;
const END_EVENT_ID: i64 = i64::MAX;

#[derive(Clone, Copy, Debug)]
enum HistoryReadKind {
    DecisionPoll,
    EagerDecision,
    QueryDecision,
    PublicHistory,
    CloseEvent,
    RawHistory,
    RawCloseEvent,
}

fn trace_history_page(
    kind: HistoryReadKind,
    request: &ReadHistoryBranchRequest,
    response: &cadence_persistence::history_reader::ReadHistoryBranchResponse,
) {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::sync::OnceLock;

    if !tracing::enabled!(target: "decision_history_reads", tracing::Level::INFO) {
        return;
    }
    // Diagnostic only. Key accepted durable batches by shard, branch and exact encoded bytes.
    // A full map or an ancestor read through a different branch can only miss repeats.
    static SEEN: OnceLock<Mutex<HashMap<u64, u8>>> = OnceLock::new();
    const MAX_KEYS: usize = 500_000;
    const DECISION_KINDS: u8 = (1 << HistoryReadKind::DecisionPoll as u8)
        | (1 << HistoryReadKind::EagerDecision as u8)
        | (1 << HistoryReadKind::QueryDecision as u8);

    let mut branch = DefaultHasher::new();
    request.shard_id.hash(&mut branch);
    request.branch_token.hash(&mut branch);
    let keys = response.raw_blobs.iter().map(|blob| {
        let mut key = branch.clone();
        blob.hash(&mut key);
        key.finish()
    });

    let mut events = 0;
    let mut repeated_batches = 0;
    let mut repeated_events = 0;
    let mut repeated_bytes = 0;
    let mut seen_in_decision_batches = 0;
    let mut seen_in_decision_events = 0;
    let mut skipped_keys = 0;
    {
        let mut seen = SEEN.get_or_init(Mutex::default).lock().unwrap();
        for ((key, batch), blob) in keys.zip(&response.batches).zip(&response.raw_blobs) {
            events += batch.len();
            if let Some(previous) = seen.get_mut(&key) {
                repeated_batches += 1;
                repeated_events += batch.len();
                repeated_bytes += blob.len();
                if *previous & DECISION_KINDS != 0 {
                    seen_in_decision_batches += 1;
                    seen_in_decision_events += batch.len();
                }
                *previous |= 1 << kind as u8;
            } else if seen.len() < MAX_KEYS {
                seen.insert(key, 1 << kind as u8);
            } else {
                skipped_keys += 1;
            }
        }
    }
    tracing::info!(
        target: "decision_history_reads",
        ?kind,
        continuation = u8::from(!request.next_page_token.is_empty()),
        more = u8::from(!response.next_page_token.is_empty()),
        accepted_batches = response.batches.len(),
        decoded_bytes = response.size,
        events,
        repeated_batches,
        repeated_events,
        repeated_bytes,
        seen_in_decision_batches,
        seen_in_decision_events,
        skipped_keys,
        "history page counts"
    );
}

/// Persistence-backed history reader (Go `HistoryManager` on the Frontend).
#[derive(Clone, Debug)]
pub struct HistoryAccess {
    store: Arc<dyn HistoryNodeStore>,
    num_shards: i32,
}

/// Go `common.WorkflowIDToHistoryShard`.
pub fn workflow_id_to_history_shard(workflow_id: &str, num_shards: i32) -> i32 {
    let n = num_shards.max(1) as u32;
    (cadence_common::membership::fingerprint32(workflow_id.as_bytes()) % n) as i32
}

fn read_error(error: HistoryReadError) -> CadenceError {
    match error {
        HistoryReadError::EntityNotExists(m) => {
            CadenceError::EntityNotExists(EntityNotExistsError::new(m))
        }
        HistoryReadError::InvalidRequest(m) => bad_request(m),
        HistoryReadError::ServiceBusy(m) => {
            CadenceError::ServiceBusy(cadence_api::errors::ServiceBusyError::new(m))
        }
        HistoryReadError::DataInconsistency(m)
        | HistoryReadError::Internal(m)
        | HistoryReadError::Timeout(m)
        | HistoryReadError::DbUnavailable(m) => internal(m),
    }
}

#[derive(Clone, Debug)]
struct TransientDecision {
    scheduled: st::HistoryEvent,
    started: st::HistoryEvent,
}

impl TransientDecision {
    fn from_thrift(s: &Struct) -> Option<Self> {
        Some(Self {
            scheduled: s.opt_struct::<st::HistoryEvent>(10).ok().flatten()?,
            started: s.opt_struct::<st::HistoryEvent>(20).ok().flatten()?,
        })
    }

    fn to_value(&self) -> serde_json::Value {
        serde_json::json!({
            "ScheduledEvent": serde_json::to_value(&self.scheduled).unwrap_or_default(),
            "StartedEvent": serde_json::to_value(&self.started).unwrap_or_default(),
        })
    }

    fn from_value(value: &serde_json::Value) -> Option<Self> {
        Some(Self {
            scheduled: serde_json::from_value(value.get("ScheduledEvent")?.clone()).ok()?,
            started: serde_json::from_value(value.get("StartedEvent")?.clone()).ok()?,
        })
    }
}

impl HistoryAccess {
    pub fn new(store: Arc<dyn HistoryNodeStore>, num_shards: i32) -> Self {
        Self { store, num_shards }
    }

    pub(crate) fn num_shards(&self) -> i32 {
        self.num_shards
    }

    /// Go `HistoryManager.ReadRawHistoryBranch`: durable blobs, not decoded.
    pub(crate) async fn read_raw_branch(
        &self,
        request: ReadHistoryBranchRequest,
    ) -> Result<(Vec<ty::DataBlob>, Vec<u8>), CadenceError> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            cadence_persistence::history_reader::read_raw_history_branch(store.as_ref(), &request)
        })
        .await
        .map_err(|e| internal(format!("history read task failed: {e}")))?
        .map_err(read_error)
    }

    /// Go `persistenceutils.ReadFullPageV2Events`.
    async fn read_full_page(
        &self,
        request: ReadHistoryBranchRequest,
        kind: HistoryReadKind,
    ) -> Result<(Vec<st::HistoryEvent>, Vec<u8>), CadenceError> {
        let mut request = request;
        let mut events = Vec::new();
        loop {
            let store = self.store.clone();
            let req = request.clone();
            let response =
                tokio::task::spawn_blocking(move || {
                    let response = read_history_branch(store.as_ref(), &req)?;
                    trace_history_page(kind, &req, &response);
                    Ok(response)
                })
                    .await
                    .map_err(|e| internal(format!("history read task failed: {e}")))?
                    .map_err(read_error)?;
            events.extend(response.batches.into_iter().flatten());
            if events.len() as i64 >= request.page_size || response.next_page_token.is_empty() {
                return Ok((events, response.next_page_token));
            }
            request.next_page_token = response.next_page_token;
        }
    }

    /// Go `WorkflowHandler.getRawHistory`: one `ReadRawHistoryBranch` page; the
    /// transient decision is appended as a separate ThriftRW blob.
    #[allow(clippy::too_many_arguments)]
    async fn get_raw_history(
        &self,
        execution: &ty::WorkflowExecution,
        first_event_id: i64,
        next_event_id: i64,
        page_size: i32,
        next_page_token: Vec<u8>,
        transient: Option<&TransientDecision>,
        branch_token: &[u8],
        kind: HistoryReadKind,
    ) -> Result<(Vec<ty::DataBlob>, Vec<u8>), CadenceError> {
        let shard_id = workflow_id_to_history_shard(&execution.workflow_id, self.num_shards);
        let store = self.store.clone();
        let request = ReadHistoryBranchRequest {
            branch_token: branch_token.to_vec(),
            min_event_id: first_event_id,
            max_event_id: next_event_id,
            page_size: i64::from(page_size),
            next_page_token,
            shard_id,
        };
        let response =
            tokio::task::spawn_blocking(move || {
                let response = read_history_branch(store.as_ref(), &request)?;
                trace_history_page(kind, &request, &response);
                Ok(response)
            })
                .await
                .map_err(|e| internal(format!("history read task failed: {e}")))?
                .map_err(read_error)?;
        let mut blobs: Vec<ty::DataBlob> = response
            .raw_blobs
            .into_iter()
            .map(|data| ty::DataBlob {
                checksum: Vec::new(),
                encoding_type: Some(cadence_api::enums::EncodingType::ThriftRW),
                data,
            })
            .collect();
        if response.next_page_token.is_empty() {
            if let Some(transient) = transient {
                blobs.push(cadence_thrift::history_blob::encode(vec![
                    transient.scheduled.clone(),
                    transient.started.clone(),
                ]));
            }
        }
        Ok((blobs, response.next_page_token))
    }

    /// Go `getHistory` closure of `GetWorkflowExecutionHistory`: raw blobs when
    /// `raw` is set (events stay empty), decoded events otherwise.
    #[allow(clippy::too_many_arguments)]
    async fn get_history_or_raw(
        &self,
        raw: bool,
        close_only: bool,
        execution: &ty::WorkflowExecution,
        first_event_id: i64,
        next_event_id: i64,
        page_size: i32,
        next_page_token: Vec<u8>,
        transient: Option<&TransientDecision>,
        branch_token: &[u8],
    ) -> Result<(st::History, Vec<ty::DataBlob>, Vec<u8>), CadenceError> {
        if raw {
            let (blobs, token) = self
                .get_raw_history(
                    execution,
                    first_event_id,
                    next_event_id,
                    page_size,
                    next_page_token,
                    transient,
                    branch_token,
                    if close_only {
                        HistoryReadKind::RawCloseEvent
                    } else {
                        HistoryReadKind::RawHistory
                    },
                )
                .await?;
            Ok((st::History { events: vec![] }, blobs, token))
        } else {
            let (history, token) = self
                .get_history(
                    execution,
                    first_event_id,
                    next_event_id,
                    page_size,
                    next_page_token,
                    transient,
                    branch_token,
                    if close_only {
                        HistoryReadKind::CloseEvent
                    } else {
                        HistoryReadKind::PublicHistory
                    },
                )
                .await?;
            Ok((history, Vec::new(), token))
        }
    }

    /// Go `WorkflowHandler.getHistory`.
    #[allow(clippy::too_many_arguments)]
    async fn get_history(
        &self,
        execution: &ty::WorkflowExecution,
        first_event_id: i64,
        next_event_id: i64,
        page_size: i32,
        next_page_token: Vec<u8>,
        transient: Option<&TransientDecision>,
        branch_token: &[u8],
        kind: HistoryReadKind,
    ) -> Result<(st::History, Vec<u8>), CadenceError> {
        let is_first_page = next_page_token.is_empty();
        let shard_id = workflow_id_to_history_shard(&execution.workflow_id, self.num_shards);
        let (mut events, next_token) = self
            .read_full_page(
                ReadHistoryBranchRequest {
                    branch_token: branch_token.to_vec(),
                    min_event_id: first_event_id,
                    max_event_id: next_event_id,
                    page_size: i64::from(page_size),
                    next_page_token,
                    shard_id,
                },
                kind,
            )
            .await?;
        let is_last_page = next_token.is_empty();
        verify_history_is_complete(
            events.first().map(|e| e.event_id),
            events.last().map(|e| e.event_id),
            events.len(),
            first_event_id,
            next_event_id - 1,
            is_first_page,
            is_last_page,
            page_size.max(0) as usize,
        )
        .map_err(CadenceError::Internal)?;
        if is_last_page {
            if let Some(transient) = transient {
                // Go only logs an inconsistent transient decision.
                events.push(transient.scheduled.clone());
                events.push(transient.started.clone());
            }
        }
        Ok((st::History { events }, next_token))
    }
}

/// Matching `PollForDecisionTaskResponse` / History `RecordDecisionTaskStartedResponse`
/// reduced to what Go's `createPollForDecisionTaskResponse` consumes.
#[derive(Debug, Default)]
struct DecisionTask {
    task_token: Vec<u8>,
    execution: ty::WorkflowExecution,
    workflow_type: Option<ty::WorkflowType>,
    previous_started_event_id: Option<i64>,
    started_event_id: i64,
    attempt: i64,
    next_event_id: i64,
    backlog_count_hint: i64,
    sticky: bool,
    query: Option<tk::WorkflowQuery>,
    transient: Option<TransientDecision>,
    task_list: Option<ty::TaskList>,
    branch_token: Vec<u8>,
    scheduled_timestamp: Option<i64>,
    started_timestamp: Option<i64>,
    queries: Option<HashMap<String, tk::WorkflowQuery>>,
    total_history_bytes: i64,
    auto_config_hint: Option<ty::AutoConfigHint>,
}

/// Go `PollMutableStateRequest` fields: domain(10), execution(20),
/// expectedNextEventID(30), currentBranchToken(40), versionHistoryItem(50).
/// Go forwards the continuation token's item so History can detect a branch
/// switch (CurrentBranchChangedError).
fn poll_mutable_state_fields(
    domain_id: &str,
    execution: &ty::WorkflowExecution,
    expected_next_event_id: i64,
    current_branch_token: &[u8],
    version_history_item: Option<&ty::VersionHistoryItem>,
) -> Vec<(i16, Value)> {
    let mut fields = vec![
        (10, Value::Bytes(domain_id.as_bytes().to_vec())),
        (20, Value::Struct(execution.to_thrift())),
        (30, Value::I64(expected_next_event_id)),
    ];
    if !current_branch_token.is_empty() {
        fields.push((40, Value::Bytes(current_branch_token.to_vec())));
    }
    if let Some(item) = version_history_item {
        fields.push((50, Value::Struct(item.to_thrift())));
    }
    fields
}

fn token_version_history_item(
    token: &crate::handler_workflow_history::HistoryContinuationToken,
) -> Option<ty::VersionHistoryItem> {
    token
        .version_history_item
        .as_ref()
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

fn thrift_err(what: &str, e: impl std::fmt::Display) -> CadenceError {
    internal(format!("invalid {what}: {e}"))
}

fn transient_of(s: &Struct, id: i16) -> Option<TransientDecision> {
    match s.get(id) {
        Some(Value::Struct(inner)) => TransientDecision::from_thrift(inner),
        _ => None,
    }
}

impl DecisionTask {
    /// Matching.thrift `PollForDecisionTaskResponse`; `None` when no task.
    fn from_matching(s: &Struct) -> Result<Option<Self>, CadenceError> {
        let e = |x| thrift_err("Matching PollForDecisionTask response", x);
        let Some(execution) = s.opt_struct::<ty::WorkflowExecution>(20).map_err(e)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            task_token: s.bytes_or_empty(10).map_err(e)?,
            execution,
            workflow_type: s.opt_struct(30).map_err(e)?,
            previous_started_event_id: s.opt_i64(40).map_err(e)?,
            started_event_id: s.opt_i64(50).map_err(e)?.unwrap_or(0),
            attempt: s.opt_i64(51).map_err(e)?.unwrap_or(0),
            next_event_id: s.opt_i64(60).map_err(e)?.unwrap_or(0),
            backlog_count_hint: s.opt_i64(65).map_err(e)?.unwrap_or(0),
            sticky: s.opt_bool(70).map_err(e)?.unwrap_or(false),
            query: s.opt_struct(80).map_err(e)?,
            transient: transient_of(s, 90),
            task_list: s.opt_struct(100).map_err(e)?,
            branch_token: s.bytes_or_empty(120).map_err(e)?,
            scheduled_timestamp: s.opt_i64(130).map_err(e)?,
            started_timestamp: s.opt_i64(140).map_err(e)?,
            queries: s.opt_map_str(150).map_err(e)?,
            total_history_bytes: s.opt_i64(160).map_err(e)?.unwrap_or(0),
            auto_config_hint: s.opt_struct(170).map_err(e)?,
        }))
    }

    /// Go `common.CreateMatchingPollForDecisionTaskResponse` over History's
    /// `RecordDecisionTaskStartedResponse`.
    fn from_started(
        s: &Struct,
        execution: ty::WorkflowExecution,
        task_token: Vec<u8>,
    ) -> Result<Self, CadenceError> {
        let e = |x| thrift_err("History RecordDecisionTaskStarted response", x);
        Ok(Self {
            task_token,
            execution,
            workflow_type: s.opt_struct(10).map_err(e)?,
            previous_started_event_id: s.opt_i64(20).map_err(e)?,
            started_event_id: s.opt_i64(40).map_err(e)?.unwrap_or(0),
            attempt: s.opt_i64(60).map_err(e)?.unwrap_or(0),
            next_event_id: s.opt_i64(50).map_err(e)?.unwrap_or(0),
            backlog_count_hint: 0,
            sticky: s.opt_bool(70).map_err(e)?.unwrap_or(false),
            query: None,
            transient: transient_of(s, 80),
            task_list: s.opt_struct(90).map_err(e)?,
            branch_token: s.bytes_or_empty(110).map_err(e)?,
            scheduled_timestamp: s.opt_i64(120).map_err(e)?,
            started_timestamp: s.opt_i64(130).map_err(e)?,
            queries: s.opt_map_str(140).map_err(e)?,
            total_history_bytes: s.opt_i64(150).map_err(e)?.unwrap_or(0),
            auto_config_hint: None,
        })
    }
}

fn str_field(request: &serde_json::Value, key: &str) -> String {
    request
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

struct MutableState {
    branch_token: Vec<u8>,
    run_id: String,
    last_first_event_id: i64,
    next_event_id: i64,
    running: bool,
    last_item: ty::VersionHistoryItem,
}

impl ProductionBackend {
    fn access(&self) -> Result<&HistoryAccess, CadenceError> {
        self.history_access.as_ref().ok_or_else(|| {
            internal(
                "history persistence is not configured for this Frontend (MySQL/PostgreSQL only)",
            )
        })
    }

    fn domain_id(&self, domain: &str) -> Result<String, CadenceError> {
        match &self.domains {
            Some(lookup) => lookup.domain_id(domain),
            None => Err(internal("domain lookup is not configured")),
        }
    }

    async fn matching(
        &self,
        method: &str,
        envelope: Struct,
        timeout: Duration,
    ) -> Result<Struct, CadenceError> {
        self.matching_for("", method, envelope, timeout).await
    }

    async fn matching_for(
        &self,
        task_list: &str,
        method: &str,
        envelope: Struct,
        timeout: Duration,
    ) -> Result<Struct, CadenceError> {
        let addr = self.matching_addr_for(task_list);
        self.call_with_timeout(
            &addr,
            MATCHING_SERVICE,
            "MatchingService",
            method,
            envelope,
            timeout,
        )
        .await
    }

    /// Go `createPollForDecisionTaskResponse`.
    async fn decision_response(
        &self,
        domain_id: &str,
        task: DecisionTask,
        kind: HistoryReadKind,
    ) -> Result<tk::PollForDecisionTaskResponse, CadenceError> {
        let page_size = self.history_page_size(domain_id);
        let (history, continuation) = if task.sticky && task.query.is_some() {
            // Sticky query: the worker only needs the current state.
            (st::History { events: vec![] }, Vec::new())
        } else {
            let first_event_id = if task.sticky {
                task.previous_started_event_id.unwrap_or(0) + 1
            } else {
                FIRST_EVENT_ID
            };
            let (history, token) = self
                .access()?
                .get_history(
                    &task.execution,
                    first_event_id,
                    task.next_event_id,
                    page_size,
                    Vec::new(),
                    task.transient.as_ref(),
                    &task.branch_token,
                    if task.query.is_some() {
                        HistoryReadKind::QueryDecision
                    } else {
                        kind
                    },
                )
                .await?;
            let continuation = if token.is_empty() {
                Vec::new()
            } else {
                serialize_history_token(Some(&HistoryContinuationToken {
                    run_id: task.execution.run_id.clone(),
                    first_event_id,
                    next_event_id: task.next_event_id,
                    is_workflow_running: false,
                    persistence_token: Some(token),
                    transient_decision: task.transient.as_ref().map(TransientDecision::to_value),
                    branch_token: Some(task.branch_token.clone()),
                    version_history_item: None,
                }))
                .map_err(|e| internal(e.to_string()))?
                .unwrap_or_default()
            };
            (history, continuation)
        };
        Ok(tk::PollForDecisionTaskResponse {
            task_token: task.task_token,
            workflow_execution: Some(task.execution),
            workflow_type: task.workflow_type,
            previous_started_event_id: task.previous_started_event_id,
            started_event_id: task.started_event_id,
            attempt: task.attempt,
            backlog_count_hint: task.backlog_count_hint,
            next_event_id: task.next_event_id,
            scheduled_timestamp: task.scheduled_timestamp,
            started_timestamp: task.started_timestamp,
            history: Some(history),
            next_page_token: continuation,
            workflow_execution_task_list: task.task_list,
            query: task.query,
            query_id: None,
            queries: task.queries,
            total_history_bytes: task.total_history_bytes,
            auto_config_hint: task.auto_config_hint,
        })
    }

    /// Go `int32(wh.config.HistoryMaxPageSize(domainName))`; falls back to the
    /// 1000 default when no dynamic policy or domain name is available.
    fn history_page_size(&self, domain_id: &str) -> i32 {
        let size = self
            .history_page_size
            .as_ref()
            .zip(
                self.domains
                    .as_ref()
                    .and_then(|d| d.domain_name(domain_id).ok().flatten()),
            )
            .map_or(HISTORY_MAX_PAGE_SIZE, |(p, name)| {
                p.maximum_page_size(&name)
            });
        if size <= 0 {
            HISTORY_MAX_PAGE_SIZE
        } else {
            size
        }
    }

    fn poll_envelope(
        &self,
        request: &serde_json::Value,
        poll_key: &str,
        poll: Struct,
    ) -> Result<Struct, CadenceError> {
        let mut fields = vec![
            (10, domain_uuid(request, "domainUUID")?),
            (
                15,
                Value::Bytes(str_field(request, "pollerID").into_bytes()),
            ),
            (20, Value::Struct(poll)),
        ];
        let _ = poll_key;
        let forwarded_from = str_field(request, "forwardedFrom");
        if !forwarded_from.is_empty() {
            fields.push((30, Value::Bytes(forwarded_from.into_bytes())));
        }
        let isolation = str_field(request, "isolationGroup");
        if !isolation.is_empty() {
            fields.push((40, Value::Bytes(isolation.into_bytes())));
        }
        Ok(Struct { fields })
    }

    /// Go matching client `loadBalancer.PickReadPartition`; `None` keeps the
    /// caller's task list (no load balancer installed or no task list).
    fn pick_read_partition(
        &self,
        request: &serde_json::Value,
        task_list: Option<&ty::TaskList>,
        task_type: i32,
    ) -> Option<String> {
        let lb = self.matching_lb.as_ref()?;
        let task_list = task_list?;
        let domain_id = str_field(request, "domainUUID");
        let forwarded_from = str_field(request, "forwardedFrom");
        let partition = lb.pick_read_partition(
            task_type,
            &cadence_common::matching_lb::LbRequest {
                domain_id: &domain_id,
                task_list: &task_list.name,
                kind_normal: task_list.kind_or_default()
                    == cadence_api::enums::TaskListKind::Normal,
                forwarded_from: &forwarded_from,
                partition_config: None,
            },
            &str_field(request, "isolationGroup"),
        );
        (partition != task_list.name).then_some(partition)
    }

    fn track_poll(
        &self,
        request: &serde_json::Value,
        task_list: Option<&ty::TaskList>,
        task_list_type: i32,
    ) -> Result<Option<PollCancellation>, CadenceError> {
        let poller_id = str_field(request, "pollerID");
        let Some(task_list) = task_list.filter(|_| !poller_id.is_empty()) else {
            return Ok(None);
        };
        let list = ty::TaskList {
            name: task_list.name.clone(),
            kind: task_list.kind,
            ..Default::default()
        };
        let envelope = Struct {
            fields: vec![
                (10, domain_uuid(request, "domainUUID")?),
                (20, Value::I32(task_list_type)),
                (30, Value::Struct(list.to_thrift())),
                (40, Value::Bytes(poller_id.as_bytes().to_vec())),
            ],
        };
        self.matching_polls
            .lock()
            .expect("Matching polls lock")
            .insert(poller_id.clone(), (list.name, envelope));
        Ok(Some(PollCancellation {
            backend: self.clone(),
            poller_id,
            cancel_on_drop: true,
        }))
    }

    pub(crate) async fn cancel_matching_polls(&self) {
        let start = std::time::Instant::now();
        let polls = self
            .matching_polls
            .lock()
            .expect("Matching polls lock")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let total = polls.len();
        let mut cancelled = 0;
        if tokio::time::timeout(CANCEL_POLLS_TIMEOUT, async {
            let mut cancellations = tokio::task::JoinSet::new();
            for (partition, request) in polls {
                if cancellations.len() == CANCEL_POLLS_CONCURRENCY {
                    cancelled +=
                        usize::from(matches!(cancellations.join_next().await, Some(Ok(true))));
                }
                let backend = self.clone();
                cancellations
                    .spawn(async move { backend.cancel_matching_poll(partition, request).await });
            }
            while let Some(result) = cancellations.join_next().await {
                cancelled += usize::from(matches!(result, Ok(true)));
            }
        })
        .await
        .is_err()
        {
            tracing::warn!("Timed out cancelling outstanding Matching polls");
        }
        tracing::info!(
            cancelled,
            failed = total - cancelled,
            elapsed_ms = start.elapsed().as_millis(),
            "Finished cancelling outstanding polls"
        );
    }

    async fn cancel_matching_poll(&self, partition: String, request: Struct) -> bool {
        if let Err(error) = self
            .matching_for(
                &partition,
                "CancelOutstandingPoll",
                request,
                CANCEL_POLLS_TIMEOUT,
            )
            .await
        {
            tracing::warn!(task_list = %partition, %error, "Failed to cancel outstanding poller");
            return false;
        }
        true
    }

    /// Go matching client poll feedback (client.go PollForDecisionTask /
    /// PollForActivityTask): `provider.UpdatePartitionConfig` on the root task
    /// list and `loadBalancer.UpdateWeight` for the polled partition.
    fn poll_feedback(
        &self,
        request: &serde_json::Value,
        root: Option<&ty::TaskList>,
        polled: &str,
        task_type: i32,
        config: Option<cadence_common::matching_lb::PartitionConfig>,
        hints: Option<cadence_common::matching_lb::LoadBalancerHints>,
    ) {
        if let (Some(lb), Some(root)) = (self.matching_lb.as_ref(), root) {
            poll_feedback(
                lb,
                &str_field(request, "domainUUID"),
                &str_field(request, "forwardedFrom"),
                root,
                polled,
                task_type,
                config,
                hints,
            );
        }
    }

    pub(crate) async fn poll_decision(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let mut poll: tk::PollForDecisionTaskRequest = typed(request, "pollRequest")?;
        let root = poll.task_list.clone();
        let partition = self.pick_read_partition(
            request,
            poll.task_list.as_ref(),
            cadence_common::matching_lb::TASK_LIST_TYPE_DECISION,
        );
        if let (Some(partition), Some(task_list)) = (&partition, poll.task_list.as_mut()) {
            task_list.name = partition.clone();
        }
        let envelope = self.poll_envelope(request, "pollRequest", poll.to_thrift())?;
        let guard = self.track_poll(
            request,
            poll.task_list.as_ref(),
            cadence_common::matching_lb::TASK_LIST_TYPE_DECISION,
        )?;
        let polled = poll.task_list.as_ref().map_or("", |t| t.name.as_str());
        let reply = self
            .matching_for(polled, "PollForDecisionTask", envelope, POLL_TIMEOUT)
            .await;
        if let Some(guard) = guard {
            guard.disarm();
        }
        let reply = reply?;
        let (config, hints) = crate::grpc_outbound::poll_feedback(&reply);
        self.poll_feedback(
            request,
            root.as_ref(),
            polled,
            cadence_common::matching_lb::TASK_LIST_TYPE_DECISION,
            config,
            hints,
        );
        let Some(task) = DecisionTask::from_matching(&reply)? else {
            // Go returns the AutoConfigHint even for an empty poll.
            let hint = reply
                .opt_struct::<ty::AutoConfigHint>(170)
                .map_err(|e| thrift_err("Matching PollForDecisionTask response", e))?;
            return Ok(match hint {
                Some(h) => serde_json::json!({ "autoConfigHint": to_json(&h)? }),
                None => serde_json::json!({}),
            });
        };
        let response = self
            .decision_response(
                &str_field(request, "domainUUID"),
                task,
                HistoryReadKind::DecisionPoll,
            )
            .await;
        let response = response?;
        to_json(&response)
    }

    pub(crate) async fn poll_activity(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let mut poll: tk::PollForActivityTaskRequest = typed(request, "pollRequest")?;
        let root = poll.task_list.clone();
        let partition = self.pick_read_partition(
            request,
            poll.task_list.as_ref(),
            cadence_common::matching_lb::TASK_LIST_TYPE_ACTIVITY,
        );
        if let (Some(partition), Some(task_list)) = (&partition, poll.task_list.as_mut()) {
            task_list.name = partition.clone();
        }
        let envelope = self.poll_envelope(request, "pollRequest", poll.to_thrift())?;
        let guard = self.track_poll(
            request,
            poll.task_list.as_ref(),
            cadence_common::matching_lb::TASK_LIST_TYPE_ACTIVITY,
        )?;
        let polled = poll.task_list.as_ref().map_or("", |t| t.name.as_str());
        let reply = self
            .matching_for(polled, "PollForActivityTask", envelope, POLL_TIMEOUT)
            .await;
        if let Some(guard) = guard {
            guard.disarm();
        }
        let reply = reply?;
        let (config, hints) = crate::grpc_outbound::poll_feedback(&reply);
        self.poll_feedback(
            request,
            root.as_ref(),
            polled,
            cadence_common::matching_lb::TASK_LIST_TYPE_ACTIVITY,
            config,
            hints,
        );
        let response = tk::PollForActivityTaskResponse::from_thrift(&reply)
            .map_err(|e| thrift_err("Matching PollForActivityTask response", e))?;
        to_json(&response)
    }

    pub(crate) async fn respond_decision_completed(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let complete: tk::RespondDecisionTaskCompletedRequest = typed(request, "completeRequest")?;
        let envelope = Struct {
            fields: vec![
                (10, domain_uuid(request, "domainUUID")?),
                (20, Value::Struct(complete.to_thrift())),
            ],
        };
        let reply = self
            .history("RespondDecisionTaskCompleted", envelope)
            .await?;
        let mut response = tk::RespondDecisionTaskCompletedResponse {
            activities_to_dispatch_locally: reply
                .opt_map_str::<tk::ActivityLocalDispatchInfo>(20)
                .map_err(|e| thrift_err("History local dispatch response", e))?
                .unwrap_or_default(),
            ..Default::default()
        };
        if complete.return_new_decision_task {
            if let Some(Value::Struct(started)) = reply.get(10) {
                let token = cadence_api::tasktoken::JsonTaskTokenSerializer::deserialize(
                    &complete.task_token,
                )
                .map_err(|e| bad_request(e.to_string()))?;
                let scheduled_id = started
                    .opt_i64(30)
                    .map_err(|e| thrift_err("History started response", e))?
                    .unwrap_or(0);
                let attempt = started
                    .opt_i64(60)
                    .map_err(|e| thrift_err("History started response", e))?
                    .unwrap_or(0);
                let new_token = cadence_api::tasktoken::TaskToken {
                    domain_id: token.domain_id.clone(),
                    workflow_id: token.workflow_id.clone(),
                    run_id: token.run_id.clone(),
                    schedule_id: scheduled_id,
                    schedule_attempt: attempt,
                    ..Default::default()
                };
                let bytes = cadence_api::tasktoken::JsonTaskTokenSerializer::serialize(&new_token)
                    .map_err(|e| internal(e.to_string()))?;
                let execution = ty::WorkflowExecution {
                    workflow_id: token.workflow_id,
                    run_id: token.run_id,
                };
                let task = DecisionTask::from_started(started, execution, bytes)?;
                response.decision_task = Some(
                    self.decision_response(&token.domain_id, task, HistoryReadKind::EagerDecision)
                        .await?,
                );
            }
        }
        to_json(&response)
    }

    pub(crate) async fn respond_query_completed(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let task_list: ty::TaskList = typed(request, "taskList")?;
        let completed: tk::RespondQueryTaskCompletedRequest = typed(request, "completedRequest")?;
        let envelope = Struct {
            fields: vec![
                (10, domain_uuid(request, "domainUUID")?),
                (20, Value::Struct(task_list.to_thrift())),
                (30, Value::Bytes(str_field(request, "taskID").into_bytes())),
                (40, Value::Struct(completed.to_thrift())),
            ],
        };
        self.matching_for(
            &task_list.name,
            "RespondQueryTaskCompleted",
            envelope,
            Duration::from_secs(30),
        )
        .await?;
        Ok(serde_json::json!({}))
    }

    pub(crate) async fn describe_task_list(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let desc: tk::DescribeTaskListRequest = typed(request, "descRequest")?;
        let envelope = Struct {
            fields: vec![
                (10, domain_uuid(request, "domainUUID")?),
                (20, Value::Struct(desc.to_thrift())),
            ],
        };
        let reply = self
            .matching_for(
                desc.task_list.as_ref().map_or("", |t| t.name.as_str()),
                "DescribeTaskList",
                envelope,
                Duration::from_secs(30),
            )
            .await?;
        to_json(
            &tk::DescribeTaskListResponse::from_thrift(&reply)
                .map_err(|e| thrift_err("DescribeTaskList response", e))?,
        )
    }

    pub(crate) async fn list_task_list_partitions(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let list = tk::ListTaskListPartitionsRequest {
            domain: str_field(request, "domain"),
            task_list: typed(request, "taskList")?,
        };
        let reply = self
            .matching(
                "ListTaskListPartitions",
                list.to_thrift(),
                Duration::from_secs(30),
            )
            .await?;
        to_json(
            &tk::ListTaskListPartitionsResponse::from_thrift(&reply)
                .map_err(|e| thrift_err("ListTaskListPartitions response", e))?,
        )
    }

    pub(crate) async fn get_task_lists_by_domain(
        &self,
        request: &serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let req = tk::GetTaskListsByDomainRequest {
            domain: str_field(request, "domain"),
        };
        let reply = self
            .matching(
                "GetTaskListsByDomain",
                req.to_thrift(),
                Duration::from_secs(30),
            )
            .await?;
        to_json(
            &tk::GetTaskListsByDomainResponse::from_thrift(&reply)
                .map_err(|e| thrift_err("GetTaskListsByDomain response", e))?,
        )
    }

    /// History `PollMutableState` (Go `queryHistory` closure).
    async fn poll_mutable_state(
        &self,
        domain_id: &str,
        execution: &ty::WorkflowExecution,
        expected_next_event_id: i64,
        current_branch_token: &[u8],
        version_history_item: Option<&ty::VersionHistoryItem>,
        long_poll: bool,
    ) -> Result<MutableState, CadenceError> {
        let fields = poll_mutable_state_fields(
            domain_id,
            execution,
            expected_next_event_id,
            current_branch_token,
            version_history_item,
        );
        let timeout = if long_poll {
            POLL_TIMEOUT
        } else {
            Duration::from_secs(30)
        };
        let envelope = Struct { fields };
        let reply = crate::workflow_backend::retry_history_call(
            || self.history_addr_for_workflow(&execution.workflow_id),
            |address| {
                let envelope = envelope.clone();
                async move {
                    self.call_with_timeout(
                        &address,
                        "cadence-history",
                        "HistoryService",
                        "PollMutableState",
                        envelope,
                        timeout,
                    )
                    .await
                }
            },
            timeout,
        )
        .await?;
        let e = |x| thrift_err("PollMutableState response", x);
        let run_id = reply
            .opt_struct::<ty::WorkflowExecution>(10)
            .map_err(e)?
            .map(|x| x.run_id)
            .unwrap_or_default();
        let histories = match reply.get(130) {
            Some(Value::Struct(v)) => ty::VersionHistories {
                current_version_history_index: v.opt_i32(10).map_err(e)?.unwrap_or(0),
                histories: v
                    .opt_list::<ty::VersionHistory>(20)
                    .map_err(e)?
                    .unwrap_or_default(),
            },
            _ => ty::VersionHistories::default(),
        };
        let close_state = reply.opt_i32(150).map_err(e)?.unwrap_or(0);
        let last_item = histories
            .histories
            .get(histories.current_version_history_index.max(0) as usize)
            .and_then(|h| h.items.last().cloned())
            .ok_or_else(|| {
                internal("failed to get the current version from the response from history: version history is empty")
            })?;
        Ok(MutableState {
            branch_token: reply.bytes_or_empty(110).map_err(e)?,
            run_id,
            last_first_event_id: reply.opt_i64(40).map_err(e)?.unwrap_or(0),
            next_event_id: reply.opt_i64(30).map_err(e)?.unwrap_or(0),
            running: close_state == 0,
            last_item,
        })
    }

    /// History `GetMutableState` fields the export needs (Go
    /// `newExportContinuationToken`).
    async fn get_mutable_state_for_export(
        &self,
        domain_id: &str,
        execution: &ty::WorkflowExecution,
    ) -> Result<crate::workflow_export::ExportMutableState, CadenceError> {
        // Go's thrift mapper always sends `expectedNextEventId` (0 here).
        let envelope = Struct {
            fields: vec![
                (10, Value::Bytes(domain_id.as_bytes().to_vec())),
                (20, Value::Struct(execution.to_thrift())),
                (30, Value::I64(0)),
            ],
        };
        let timeout = Duration::from_secs(30);
        let reply = crate::workflow_backend::retry_history_call(
            || self.history_addr_for_workflow(&execution.workflow_id),
            |address| {
                let envelope = envelope.clone();
                async move {
                    self.call_with_timeout(
                        &address,
                        "cadence-history",
                        "HistoryService",
                        "GetMutableState",
                        envelope,
                        timeout,
                    )
                    .await
                }
            },
            timeout,
        )
        .await?;
        let e = |x| thrift_err("GetMutableState response", x);
        let version_histories = match reply.get(170) {
            Some(Value::Struct(v)) => ty::VersionHistories {
                current_version_history_index: v.opt_i32(10).map_err(e)?.unwrap_or(0),
                histories: v
                    .opt_list::<ty::VersionHistory>(20)
                    .map_err(e)?
                    .unwrap_or_default(),
            },
            _ => ty::VersionHistories::default(),
        };
        Ok(crate::workflow_export::ExportMutableState {
            execution: reply.opt_struct::<ty::WorkflowExecution>(10).map_err(e)?,
            is_running: reply.opt_bool(100).map_err(e)?.unwrap_or(false),
            workflow_state: reply.opt_i32(150).map_err(e)?,
            previous_started_event_id: reply.opt_i64(35).map_err(e)?.unwrap_or(0),
            version_histories,
        })
    }

    /// Go `WorkflowHandler.ExportWorkflowExecution` after validation.
    pub(crate) async fn export_workflow_execution(
        &self,
        request: serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let req: ty::ExportWorkflowExecutionRequest = serde_json::from_value(request)
            .map_err(|e| bad_request(format!("invalid request: {e}")))?;
        let domain_id = self.domain_id(&req.domain)?;
        let access = self.access()?;
        let source = ExportBackendSource {
            backend: self,
            access,
        };
        let response = crate::workflow_export::export_workflow_execution(
            &source,
            &req,
            &domain_id,
            &self.current_cluster_name,
            access.num_shards(),
        )
        .await?;
        to_json(&response)
    }

    /// Go `WorkflowHandler.GetWorkflowExecutionHistory` after validation and
    /// archival handling (raw-history responses are not produced).
    pub(crate) async fn get_workflow_execution_history(
        &self,
        request: serde_json::Value,
    ) -> Result<serde_json::Value, CadenceError> {
        let raw_enabled = request
            .get("__rawHistory")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        let req: st::GetWorkflowExecutionHistoryRequest = serde_json::from_value(request)
            .map_err(|e| bad_request(format!("invalid request: {e}")))?;
        let domain_id = self.domain_id(&req.domain)?;
        let access = self.access()?;
        let mut page_size = req.maximum_page_size;
        if page_size <= 0 {
            page_size = HISTORY_MAX_PAGE_SIZE;
        }
        page_size = page_size.min(HISTORY_MAX_PAGE_SIZE);
        let long_poll = req.wait_for_new_event;
        let close_event_only =
            req.history_event_filter_type == Some(cadence_api::HistoryEventFilterType::CloseEvent);
        let mut execution = req.execution.clone().unwrap_or_default();

        let mut token = HistoryContinuationToken::default();
        let mut last_first_event_id = FIRST_EVENT_ID;
        let mut next_event_id = 0_i64;
        let mut running = false;

        if !req.next_page_token.is_empty() {
            token = deserialize_history_token(&req.next_page_token)
                .map_err(|_| bad_request("Invalid NextPageToken."))?;
            validate_history_run_id(&execution.run_id, &token).map_err(CadenceError::BadRequest)?;
            execution.run_id = token.run_id.clone();
            if token
                .persistence_token
                .as_deref()
                .is_none_or(<[u8]>::is_empty)
                && long_poll
                && token.is_workflow_running
            {
                let query_next = if close_event_only {
                    END_EVENT_ID
                } else {
                    token.next_event_id
                };
                let token_item = token_version_history_item(&token);
                let state = self
                    .poll_mutable_state(
                        &domain_id,
                        &execution,
                        query_next,
                        token.branch_token.as_deref().unwrap_or_default(),
                        token_item.as_ref(),
                        true,
                    )
                    .await?;
                token.branch_token = Some(state.branch_token);
                last_first_event_id = state.last_first_event_id;
                next_event_id = state.next_event_id;
                running = state.running;
                token.version_history_item = serde_json::to_value(&state.last_item).ok();
                token.first_event_id = token.next_event_id;
                token.next_event_id = next_event_id;
                token.is_workflow_running = running;
            }
        } else {
            let query_next = if close_event_only {
                END_EVENT_ID
            } else {
                FIRST_EVENT_ID
            };
            let state = self
                .poll_mutable_state(&domain_id, &execution, query_next, &[], None, false)
                .await?;
            token.branch_token = Some(state.branch_token);
            last_first_event_id = state.last_first_event_id;
            next_event_id = state.next_event_id;
            running = state.running;
            token.version_history_item = serde_json::to_value(&state.last_item).ok();
            execution.run_id = state.run_id.clone();
            token.run_id = state.run_id;
            token.first_event_id = FIRST_EVENT_ID;
            token.next_event_id = next_event_id;
            token.is_workflow_running = running;
            token.persistence_token = None;
        }

        let transient = token
            .transient_decision
            .as_ref()
            .and_then(TransientDecision::from_value);
        let branch_token = token.branch_token.clone().unwrap_or_default();
        let mut history = st::History { events: vec![] };
        let mut raw_history: Vec<ty::DataBlob> = Vec::new();
        let mut token_out = Some(token);

        if close_event_only {
            if !running {
                let (h, blobs, _) = access
                    .get_history_or_raw(
                        raw_enabled,
                        true,
                        &execution,
                        last_first_event_id,
                        next_event_id,
                        page_size,
                        Vec::new(),
                        transient.as_ref(),
                        &branch_token,
                    )
                    .await?;
                history = h;
                raw_history = blobs;
                if raw_enabled {
                    if raw_history.len() > 1 {
                        raw_history = raw_history.split_off(raw_history.len() - 1);
                    }
                } else if history.events.len() > 1 {
                    history.events = history.events.split_off(history.events.len() - 1);
                }
                token_out = None;
            } else if long_poll {
                if let Some(t) = token_out.as_mut() {
                    t.persistence_token = None;
                }
            } else {
                token_out = None;
            }
        } else {
            let t = token_out.as_mut().expect("token present");
            if t.first_event_id >= t.next_event_id {
                if !running {
                    token_out = None;
                }
            } else {
                let (h, blobs, persistence_token) = access
                    .get_history_or_raw(
                        raw_enabled,
                        false,
                        &execution,
                        t.first_event_id,
                        t.next_event_id,
                        page_size,
                        t.persistence_token.clone().unwrap_or_default(),
                        transient.as_ref(),
                        &branch_token,
                    )
                    .await?;
                history = h;
                raw_history = blobs;
                let exhausted = persistence_token.is_empty();
                t.persistence_token = if exhausted {
                    None
                } else {
                    Some(persistence_token)
                };
                if exhausted && (!t.is_workflow_running || !long_poll) {
                    token_out = None;
                }
            }
        }

        let next_page_token = serialize_history_token(token_out.as_ref())
            .map_err(|e| internal(e.to_string()))?
            .unwrap_or_default();
        to_json(&st::GetWorkflowExecutionHistoryResponse {
            history: Some(history),
            raw_history,
            next_page_token,
            archived: false,
        })
    }
}

/// `ExportSource` over the production History client and history persistence.
struct ExportBackendSource<'x> {
    backend: &'x ProductionBackend,
    access: &'x HistoryAccess,
}

impl crate::workflow_export::ExportSource for ExportBackendSource<'_> {
    fn get_mutable_state<'a>(
        &'a self,
        domain_id: &'a str,
        execution: &'a ty::WorkflowExecution,
    ) -> crate::workflow_export::ExportFuture<'a, crate::workflow_export::ExportMutableState> {
        Box::pin(async move {
            self.backend
                .get_mutable_state_for_export(domain_id, execution)
                .await
        })
    }

    fn read_raw_history<'a>(
        &'a self,
        request: crate::workflow_export::RawRead,
    ) -> crate::workflow_export::ExportFuture<'a, (Vec<ty::DataBlob>, Vec<u8>)> {
        Box::pin(async move {
            self.access
                .read_raw_branch(ReadHistoryBranchRequest {
                    branch_token: request.branch_token,
                    min_event_id: request.min_event_id,
                    max_event_id: request.max_event_id,
                    page_size: request.page_size,
                    next_page_token: request.next_page_token,
                    shard_id: request.shard_id,
                })
                .await
        })
    }
}

impl crate::archive_readers::ExecutionProbe for ProductionBackend {
    fn exists<'a>(
        &'a self,
        domain_id: &'a str,
        workflow_id: &'a str,
        run_id: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, CadenceError>> + Send + 'a>>
    {
        Box::pin(async move {
            let execution = ty::WorkflowExecution {
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
            };
            match self
                .poll_mutable_state(domain_id, &execution, FIRST_EVENT_ID, &[], None, false)
                .await
            {
                Ok(_) => Ok(true),
                Err(CadenceError::EntityNotExists(_)) => Ok(false),
                Err(e) => Err(e),
            }
        })
    }
}

#[cfg(test)]
mod decision_time_precision_tests {
    use super::*;
    use cadence_thrift::value::{Struct, Value};

    fn with_times(execution_field: i16, scheduled: (i16, i64), started: (i16, i64)) -> Struct {
        let execution = Struct {
            fields: vec![
                (10, Value::Bytes(b"wf".to_vec())),
                (20, Value::Bytes(b"run".to_vec())),
            ],
        };
        Struct {
            fields: vec![
                (execution_field, Value::Struct(execution)),
                (scheduled.0, Value::I64(scheduled.1)),
                (started.0, Value::I64(started.1)),
            ],
        }
    }

    #[test]
    fn decision_task_times_keep_nanosecond_precision_from_matching_and_history() {
        let scheduled = 1_793_743_359_616_951_114_i64;
        let started = 1_793_743_359_700_000_001_i64;
        let matching = with_times(20, (130, scheduled), (140, started));
        let task = DecisionTask::from_matching(&matching).unwrap().unwrap();
        assert_eq!(task.scheduled_timestamp, Some(scheduled));
        assert_eq!(task.started_timestamp, Some(started));

        let history = with_times(999, (120, scheduled), (130, started));
        let exec = ty::WorkflowExecution {
            workflow_id: "wf".into(),
            run_id: "run".into(),
        };
        let task = DecisionTask::from_started(&history, exec, vec![]).unwrap();
        assert_eq!(task.scheduled_timestamp, Some(scheduled));
        assert_eq!(task.started_timestamp, Some(started));
    }
}

pub(crate) type MatchingPolls = Arc<Mutex<HashMap<String, (String, Struct)>>>;

struct PollCancellation {
    backend: ProductionBackend,
    poller_id: String,
    cancel_on_drop: bool,
}

impl PollCancellation {
    fn disarm(mut self) {
        self.cancel_on_drop = false;
    }
}

impl Drop for PollCancellation {
    fn drop(&mut self) {
        let poll = self
            .backend
            .matching_polls
            .lock()
            .expect("Matching polls lock")
            .remove(&self.poller_id);
        let Some((partition, request)) = poll.filter(|_| self.cancel_on_drop) else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let backend = self.backend.clone();
        runtime.spawn(async move {
            backend.cancel_matching_poll(partition, request).await;
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn poll_feedback(
    lb: &cadence_common::matching_lb::MatchingLoadBalancer,
    domain_id: &str,
    forwarded_from: &str,
    root: &ty::TaskList,
    polled: &str,
    task_type: i32,
    config: Option<cadence_common::matching_lb::PartitionConfig>,
    hints: Option<cadence_common::matching_lb::LoadBalancerHints>,
) {
    let normal = root.kind_or_default() == cadence_api::enums::TaskListKind::Normal;
    lb.provider()
        .update_partition_config(domain_id, &root.name, normal, task_type, config);
    lb.update_weight(
        task_type,
        &cadence_common::matching_lb::LbRequest {
            domain_id,
            task_list: &root.name,
            kind_normal: normal,
            forwarded_from,
            partition_config: None,
        },
        polled,
        hints,
    );
}

#[cfg(test)]
mod poll_tracking_tests {
    use super::*;
    use cadence_common::matching_lb::{LbDynamicConfig, MatchingLoadBalancer, PartitionConfig};

    #[test]
    fn cancellation_uses_the_matching_partition_without_changing_the_request() {
        let backend = ProductionBackend::new(String::new(), String::new());
        let request = serde_json::json!({
            "domainUUID": "47b31d32-8294-49ed-98f9-c88e6d550a6e",
            "pollerID": "poller",
            "pollRequest": { "taskList": { "name": "queue" } }
        });
        let partition = ty::TaskList {
            name: "/__cadence_sys/queue/2".into(),
            kind: Some(cadence_api::enums::TaskListKind::Normal),
            ..Default::default()
        };
        let guard = backend
            .track_poll(&request, Some(&partition), 1)
            .unwrap()
            .unwrap();
        let outstanding = backend.matching_polls.lock().unwrap();
        let (name, envelope) = outstanding.get("poller").unwrap();
        assert_eq!(name, &partition.name);
        assert_eq!(
            envelope.opt_struct::<ty::TaskList>(30).unwrap(),
            Some(partition)
        );
        assert_eq!(envelope.opt_i32(20).unwrap(), Some(1));
        assert_eq!(envelope.opt_string(40).unwrap().as_deref(), Some("poller"));
        assert_eq!(request["pollRequest"]["taskList"]["name"], "queue");
        drop(outstanding);
        guard.disarm();
        assert!(backend.matching_polls.lock().unwrap().is_empty());
    }

    struct Dc;
    impl LbDynamicConfig for Dc {
        fn domain_name(&self, _: &str) -> Option<String> {
            Some("d".into())
        }
        fn num_read_partitions(&self, _: &str, _: &str, _: i32) -> i64 {
            1
        }
        fn num_write_partitions(&self, _: &str, _: &str, _: i32) -> i64 {
            1
        }
        fn read_from_cache(&self, _: &str, _: &str, _: i32) -> bool {
            true
        }
        fn strategy(&self, _: &str, _: &str, _: i32) -> String {
            "weighted".into()
        }
        fn isolation_assignment_enabled(&self, _: &str) -> bool {
            false
        }
    }

    #[test]
    fn poll_feedback_updates_root_partition_config() {
        let lb = MatchingLoadBalancer::new(Arc::new(Dc));
        let root = ty::TaskList {
            name: "tl".into(),
            ..Default::default()
        };
        let config = PartitionConfig::from_parts(4, 3, HashMap::new(), 2, HashMap::new());
        poll_feedback(
            &lb,
            "id",
            "",
            &root,
            "/__cadence_sys/tl/2",
            0,
            Some(config.clone()),
            None,
        );
        assert_eq!(lb.provider().partition_config("id", "tl", true, 0), config);
        assert_eq!(
            lb.provider().number_of_read_partitions("id", "tl", true, 0),
            3
        );
    }
}

#[cfg(test)]
mod poll_version_history_item_tests {
    use super::*;

    #[test]
    fn poll_mutable_state_forwards_continuation_version_history_item() {
        let exec = ty::WorkflowExecution::default();
        let item = ty::VersionHistoryItem {
            event_id: 9,
            version: 3,
        };
        let f = poll_mutable_state_fields("d", &exec, 5, b"bt", Some(&item));
        let (id, v) = f.last().unwrap();
        assert_eq!(*id, 50);
        let Value::Struct(st) = v else { panic!() };
        assert_eq!(st.opt_i64(10).unwrap(), Some(9));
        assert_eq!(st.opt_i64(20).unwrap(), Some(3));
        assert!(poll_mutable_state_fields("d", &exec, 5, b"", None)
            .iter()
            .all(|(id, _)| *id != 50));
    }

    #[test]
    fn token_item_is_decoded_for_forwarding() {
        let t = crate::handler_workflow_history::HistoryContinuationToken {
            version_history_item: Some(serde_json::json!({"eventID": 2, "version": 7})),
            ..Default::default()
        };
        let i = token_version_history_item(&t).unwrap();
        assert_eq!((i.event_id, i.version), (2, 7));
    }
}
