//! Port of Go `service/frontend/api/export_workflow.go` (`ExportWorkflowExecution`).
//!
//! The export returns the raw serialized history batches of one run, page by
//! page, and stops at a point from which an imported workflow can schedule its
//! next decision. Raw batch bytes are never re-encoded; only a CRC-32/IEEE
//! checksum (little endian) is attached to every returned blob.
#![allow(clippy::result_large_err)]

use std::future::Future;
use std::pin::Pin;

use cadence_api::enums::EventType;
use cadence_api::errors::CadenceError;
use cadence_api::service_types::HistoryEvent;
use cadence_api::types::{
    DataBlob, ExportWorkflowExecutionRequest, ExportWorkflowExecutionResponse, VersionHistories,
    WorkflowExecution,
};
use cadence_persistence::version_history::{VersionHistoriesExt, VersionHistoryExt};
use serde::{Deserialize, Serialize};

use crate::workflow_backend::{bad_request, internal};

/// Go `exportVersion`.
pub const EXPORT_VERSION: i32 = 1;
/// Go `constants.GetHistoryMaxPageSize`.
const GET_HISTORY_MAX_PAGE_SIZE: i32 = 1000;
/// Go `constants.FirstEventID`.
const FIRST_EVENT_ID: i64 = 1;
/// Go `persistence.WorkflowStateZombie`.
const WORKFLOW_STATE_ZOMBIE: i32 = 3;

pub(crate) const ERR_NEXT_PAGE_TOKEN_INVALID: &str = "Invalid NextPageToken.";
pub(crate) const ERR_NEXT_PAGE_TOKEN_DOMAIN: &str =
    "Domain in the request does not match the NextPageToken.";
pub(crate) const ERR_NEXT_PAGE_TOKEN_WORKFLOW_ID: &str =
    "WorkflowID in the request does not match the NextPageToken.";
pub(crate) const ERR_NEXT_PAGE_TOKEN_RUN_ID: &str =
    "RunID in the request does not match the NextPageToken.";
pub(crate) const ERR_TOKEN_OTHER_CLUSTER: &str =
    "NextPageToken is from a different cluster. Start the export again without a NextPageToken.";

pub(crate) type ExportFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, CadenceError>> + Send + 'a>>;

/// The fields of History's `GetMutableStateResponse` the export needs.
#[derive(Clone, Debug, Default)]
pub(crate) struct ExportMutableState {
    pub execution: Option<WorkflowExecution>,
    pub is_running: bool,
    pub workflow_state: Option<i32>,
    pub previous_started_event_id: i64,
    pub version_histories: VersionHistories,
}

/// Go `persistence.ReadHistoryBranchRequest` for `ReadRawHistoryBranch`.
#[derive(Clone, Debug)]
pub(crate) struct RawRead {
    pub branch_token: Vec<u8>,
    pub min_event_id: i64,
    /// Exclusive.
    pub max_event_id: i64,
    pub page_size: i64,
    pub next_page_token: Vec<u8>,
    pub shard_id: i32,
}

/// Outbound calls of the export: History `GetMutableState` and the persistence
/// `ReadRawHistoryBranch`.
pub(crate) trait ExportSource: Send + Sync {
    fn get_mutable_state<'a>(
        &'a self,
        domain_id: &'a str,
        execution: &'a WorkflowExecution,
    ) -> ExportFuture<'a, ExportMutableState>;

    fn read_raw_history<'a>(
        &'a self,
        request: RawRead,
    ) -> ExportFuture<'a, (Vec<DataBlob>, Vec<u8>)>;
}

/// Go `exportContinuationToken` (same JSON field names and byte encoding, so a
/// token is interchangeable with the Go Frontend's).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExportContinuationToken {
    #[serde(
        rename = "branchToken",
        default,
        serialize_with = "cadence_api::b64::serialize_opt_bytes",
        deserialize_with = "cadence_api::b64::deserialize_opt_bytes"
    )]
    pub branch_token: Option<Vec<u8>>,
    #[serde(rename = "maxEventID", default)]
    pub max_event_id: i64,
    #[serde(rename = "shardID", default)]
    pub shard_id: i32,
    #[serde(rename = "execution", default)]
    pub execution: Option<WorkflowExecution>,
    #[serde(rename = "domainID", default)]
    pub domain_id: String,
    #[serde(rename = "domainName", default)]
    pub domain_name: String,
    /// The cluster that serves the export. The branch token and the
    /// persistence token are local to it.
    #[serde(rename = "clusterName", default)]
    pub cluster_name: String,
    #[serde(
        rename = "persistenceToken",
        default,
        serialize_with = "cadence_api::b64::serialize_opt_bytes",
        deserialize_with = "cadence_api::b64::deserialize_opt_bytes"
    )]
    pub persistence_token: Option<Vec<u8>>,
}

impl ExportContinuationToken {
    fn execution_workflow_id(&self) -> &str {
        self.execution
            .as_ref()
            .map_or("", |execution| execution.workflow_id.as_str())
    }

    fn execution_run_id(&self) -> &str {
        self.execution
            .as_ref()
            .map_or("", |execution| execution.run_id.as_str())
    }
}

/// Go `crc32.ChecksumIEEE` (reflected polynomial 0xEDB88320).
pub(crate) fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for byte in data {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// Go `DeserializeBatchEvents`: empty data has no events.
fn deserialize_batch(blob: &DataBlob) -> Result<Vec<HistoryEvent>, CadenceError> {
    if blob.data.is_empty() {
        return Ok(Vec::new());
    }
    cadence_thrift::history_blob::decode(blob).map_err(|error| internal(error.to_string()))
}

/// Go `isExportStopEvent`: an event ends a decision task, so the imported
/// workflow can schedule its next decision, or it closes the workflow.
pub(crate) fn is_export_stop_event(event: &HistoryEvent) -> bool {
    matches!(
        event.event_type,
        Some(
            EventType::DecisionTaskStarted
                | EventType::DecisionTaskTimedOut
                | EventType::DecisionTaskFailed
                | EventType::WorkflowExecutionCompleted
                | EventType::WorkflowExecutionFailed
                | EventType::WorkflowExecutionTimedOut
                | EventType::WorkflowExecutionCanceled
                | EventType::WorkflowExecutionTerminated
                | EventType::WorkflowExecutionContinuedAsNew
        )
    )
}

/// Go `checkExportLastEvent`.
pub(crate) fn check_export_last_event(event: &HistoryEvent) -> Result<(), CadenceError> {
    if is_export_stop_event(event) {
        return Ok(());
    }
    if event.event_type == Some(EventType::DecisionTaskCompleted) {
        return Err(bad_request(format!(
            "LastEventID cannot be a DecisionTaskCompleted event: use the DecisionTaskStarted event ID {}",
            event.event_id - 1
        )));
    }
    let name = event
        .event_type
        .map_or_else(|| "WorkflowExecutionStarted".to_owned(), |t| format!("{t:?}"));
    Err(bad_request(format!(
        "LastEventID {} must be a DecisionTaskStarted, DecisionTaskTimedOut, DecisionTaskFailed or workflow close event, got: {}",
        event.event_id, name
    )))
}

/// Go `findExportLastEventInPage`: true when the last batch of the page has
/// the last event of the export. It fails when the batch has the event but the
/// event does not end the batch, or when an export cannot stop at the event.
pub(crate) fn find_export_last_event_in_page(
    blobs: &[DataBlob],
    export_last_event_id: i64,
) -> Result<bool, CadenceError> {
    let Some(blob) = blobs.last() else {
        return Ok(false);
    };
    let events = deserialize_batch(blob)?;
    let Some(last) = events.last() else {
        return Ok(false);
    };
    if last.event_id >= export_last_event_id {
        if last.event_id != export_last_event_id {
            return Err(bad_request(format!(
                "LastEventID {export_last_event_id} must be the last event of a history batch, its batch ends at event {}",
                last.event_id
            )));
        }
        check_export_last_event(last)?;
        return Ok(true);
    }
    Ok(false)
}

/// Go `readExportStopEvent`: the last event that ends its batch and that an
/// export can stop at, in the batches from `min_event_id` to `last_event_id`;
/// 0 when there is none.
async fn read_export_stop_event(
    source: &dyn ExportSource,
    branch_token: &[u8],
    min_event_id: i64,
    last_event_id: i64,
    shard_id: i32,
) -> Result<i64, CadenceError> {
    let mut stop_event_id = 0;
    let mut page_token = Vec::new();
    loop {
        let (blobs, next) = source
            .read_raw_history(RawRead {
                branch_token: branch_token.to_vec(),
                min_event_id,
                max_event_id: last_event_id + 1,
                page_size: i64::from(GET_HISTORY_MAX_PAGE_SIZE),
                next_page_token: page_token,
                shard_id,
            })
            .await?;
        for blob in &blobs {
            let events = deserialize_batch(blob)?;
            if let Some(last) = events.last() {
                if is_export_stop_event(last) {
                    stop_event_id = last.event_id;
                }
            }
        }
        if next.is_empty() {
            return Ok(stop_event_id);
        }
        page_token = next;
    }
}

/// Go `findExportStopEvent`: first read only the batches from the last
/// completed decision, and read the whole history when that cannot give it.
async fn find_export_stop_event(
    source: &dyn ExportSource,
    branch_token: &[u8],
    previous_started_event_id: i64,
    last_event_id: i64,
    shard_id: i32,
) -> Result<i64, CadenceError> {
    if previous_started_event_id > FIRST_EVENT_ID {
        let result = read_export_stop_event(
            source,
            branch_token,
            previous_started_event_id,
            last_event_id,
            shard_id,
        )
        .await;
        // No batch starts at or after the first event when the decision started
        // in an earlier batch and no batch came after it.
        let result = match result {
            Err(CadenceError::EntityNotExists(_)) => Ok(0),
            other => other,
        };
        match result {
            Ok(0) => {}
            other => return other,
        }
    }
    let stop_event_id =
        read_export_stop_event(source, branch_token, FIRST_EVENT_ID, last_event_id, shard_id)
            .await?;
    if stop_event_id == 0 {
        return Err(bad_request(
            "The running workflow has no event that the export can stop at.",
        ));
    }
    Ok(stop_event_id)
}

/// Go `newExportContinuationToken`.
async fn new_continuation_token(
    source: &dyn ExportSource,
    request: &ExportWorkflowExecutionRequest,
    domain_id: &str,
    current_cluster: &str,
    num_shards: i32,
) -> Result<ExportContinuationToken, CadenceError> {
    let requested = request.execution.clone().unwrap_or_default();
    let state = source.get_mutable_state(domain_id, &requested).await?;

    // A zombie lost a run conflict, so its history is not the history of the workflow.
    if state.workflow_state == Some(WORKFLOW_STATE_ZOMBIE) {
        return Err(bad_request("Cannot export a zombie workflow run."));
    }

    let current = state
        .version_histories
        .current_history()
        .map_err(|error| internal(error.message))?;
    let last_item = current
        .last_item()
        .map_err(|error| internal(error.message))?;
    let branch_token = current.branch_token.clone();

    let workflow_id = state
        .execution
        .as_ref()
        .map_or("", |execution| execution.workflow_id.as_str());
    let shard_id = crate::workflow_matching::workflow_id_to_history_shard(workflow_id, num_shards);

    let mut max_event_id = last_item.event_id + 1;
    if let Some(last_event_id) = request.last_event_id {
        if last_event_id <= 0 || last_event_id > last_item.event_id {
            return Err(bad_request("LastEventID is out of range"));
        }
        max_event_id = last_event_id + 1;
    } else if state.is_running {
        // A running workflow is exported up to its last event that an export
        // can stop at, so the imported workflow can schedule its next decision.
        let last_event_id = find_export_stop_event(
            source,
            &branch_token,
            state.previous_started_event_id,
            last_item.event_id,
            shard_id,
        )
        .await?;
        max_event_id = last_event_id + 1;
    }

    Ok(ExportContinuationToken {
        branch_token: Some(branch_token),
        max_event_id,
        shard_id,
        execution: state.execution,
        domain_id: domain_id.to_owned(),
        domain_name: request.domain.clone(),
        cluster_name: current_cluster.to_owned(),
        persistence_token: None,
    })
}

/// Go `WorkflowHandler.ExportWorkflowExecution` after request validation and
/// domain-ID resolution.
pub(crate) async fn export_workflow_execution(
    source: &dyn ExportSource,
    request: &ExportWorkflowExecutionRequest,
    domain_id: &str,
    current_cluster: &str,
    num_shards: i32,
) -> Result<ExportWorkflowExecutionResponse, CadenceError> {
    let mut page_size = request.page_size;
    if page_size <= 0 || page_size > GET_HISTORY_MAX_PAGE_SIZE {
        page_size = GET_HISTORY_MAX_PAGE_SIZE;
    }

    let mut token = if request.next_page_token.is_empty() {
        // First page: there is no token yet, so make a new one.
        new_continuation_token(source, request, domain_id, current_cluster, num_shards).await?
    } else {
        // Next page: check that the token belongs to this request.
        let token: ExportContinuationToken = serde_json::from_slice(&request.next_page_token)
            .map_err(|_| bad_request(ERR_NEXT_PAGE_TOKEN_INVALID))?;
        if token.domain_id != domain_id {
            return Err(bad_request(ERR_NEXT_PAGE_TOKEN_DOMAIN));
        }
        if token.cluster_name != current_cluster {
            return Err(bad_request(ERR_TOKEN_OTHER_CLUSTER));
        }
        let requested = request.execution.clone().unwrap_or_default();
        if token.execution_workflow_id() != requested.workflow_id {
            return Err(bad_request(ERR_NEXT_PAGE_TOKEN_WORKFLOW_ID));
        }
        if !requested.run_id.is_empty() && requested.run_id != token.execution_run_id() {
            return Err(bad_request(ERR_NEXT_PAGE_TOKEN_RUN_ID));
        }
        token
    };

    let (blobs, next_persistence_token) = source
        .read_raw_history(RawRead {
            branch_token: token.branch_token.clone().unwrap_or_default(),
            min_event_id: FIRST_EVENT_ID,
            max_event_id: token.max_event_id,
            page_size: i64::from(page_size),
            next_page_token: token.persistence_token.clone().unwrap_or_default(),
            shard_id: token.shard_id,
        })
        .await?;
    let no_more_batches_left = next_persistence_token.is_empty();

    // Check if the last batch of the page has the last event requested for the
    // export. If it has it, complete the export.
    let found = find_export_last_event_in_page(&blobs, token.max_event_id - 1)?;
    if no_more_batches_left && !found {
        return Err(bad_request(format!(
            "LastEventID {} not found in the history",
            token.max_event_id - 1
        )));
    }
    let last_page = no_more_batches_left || found;

    let history_batches = blobs
        .into_iter()
        .map(|blob| DataBlob {
            checksum: crc32_ieee(&blob.data).to_le_bytes().to_vec(),
            encoding_type: blob.encoding_type,
            data: blob.data,
        })
        .collect();

    let mut next_page_token = Vec::new();
    if !last_page {
        token.persistence_token = Some(next_persistence_token);
        next_page_token = serde_json::to_vec(&token).map_err(|error| internal(error.to_string()))?;
    }

    Ok(ExportWorkflowExecutionResponse {
        execution: token.execution,
        history_batches,
        next_page_token,
        version: EXPORT_VERSION,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_api::enums::EncodingType;
    use cadence_api::errors::EntityNotExistsError;
    use cadence_api::types::{VersionHistory, VersionHistoryItem};
    use std::sync::Mutex;

    fn event(id: i64, event_type: EventType) -> HistoryEvent {
        HistoryEvent {
            event_id: id,
            event_type: Some(event_type),
            version: 1,
            ..Default::default()
        }
    }

    fn batch(events: Vec<HistoryEvent>) -> DataBlob {
        cadence_thrift::history_blob::encode(events)
    }

    /// Batches 1-3 (started, scheduled, decision started), 4-6
    /// (completed, timer, scheduled), 7-8 (decision started... see `history`).
    fn history() -> Vec<DataBlob> {
        vec![
            batch(vec![
                event(1, EventType::WorkflowExecutionStarted),
                event(2, EventType::DecisionTaskScheduled),
            ]),
            batch(vec![event(3, EventType::DecisionTaskStarted)]),
            batch(vec![
                event(4, EventType::DecisionTaskCompleted),
                event(5, EventType::TimerStarted),
            ]),
            batch(vec![event(6, EventType::TimerFired), event(7, EventType::DecisionTaskScheduled)]),
            batch(vec![event(8, EventType::DecisionTaskStarted)]),
        ]
    }

    struct Fake {
        blobs: Vec<DataBlob>,
        state: ExportMutableState,
        reads: Mutex<Vec<RawRead>>,
        read_error: Option<String>,
        /// Page size in batches used to chunk `blobs`.
        chunk: usize,
    }

    impl Fake {
        fn new(state: ExportMutableState) -> Self {
            Self {
                blobs: history(),
                state,
                reads: Mutex::new(Vec::new()),
                read_error: None,
                chunk: 100,
            }
        }
    }

    impl ExportSource for Fake {
        fn get_mutable_state<'a>(
            &'a self,
            _domain_id: &'a str,
            _execution: &'a WorkflowExecution,
        ) -> ExportFuture<'a, ExportMutableState> {
            Box::pin(async move { Ok(self.state.clone()) })
        }

        fn read_raw_history<'a>(
            &'a self,
            request: RawRead,
        ) -> ExportFuture<'a, (Vec<DataBlob>, Vec<u8>)> {
            Box::pin(async move {
                self.reads.lock().unwrap().push(request.clone());
                if let Some(message) = &self.read_error {
                    return Err(internal(message.clone()));
                }
                // A batch is in range when its first event is in [min, max).
                let in_range: Vec<DataBlob> = self
                    .blobs
                    .iter()
                    .filter(|blob| {
                        let first = deserialize_batch(blob).unwrap()[0].event_id;
                        first >= request.min_event_id && first < request.max_event_id
                    })
                    .cloned()
                    .collect();
                if in_range.is_empty() && request.next_page_token.is_empty() {
                    return Err(CadenceError::EntityNotExists(EntityNotExistsError::new(
                        "Workflow execution history not found.",
                    )));
                }
                let skip: usize = String::from_utf8(request.next_page_token.clone())
                    .ok()
                    .and_then(|text| text.parse().ok())
                    .unwrap_or(0);
                let size = (request.page_size as usize).min(self.chunk);
                let page: Vec<DataBlob> = in_range.iter().skip(skip).take(size).cloned().collect();
                // Like the SQL cursor, a full page always carries a continuation token.
                let next = if page.len() == size {
                    (skip + page.len()).to_string().into_bytes()
                } else {
                    Vec::new()
                };
                Ok((page, next))
            })
        }
    }

    fn state(is_running: bool, last_event_id: i64, previous_started: i64) -> ExportMutableState {
        ExportMutableState {
            execution: Some(WorkflowExecution::new("wf", "run")),
            is_running,
            workflow_state: Some(1),
            previous_started_event_id: previous_started,
            version_histories: VersionHistories {
                current_version_history_index: 0,
                histories: vec![VersionHistory {
                    branch_token: b"branch".to_vec(),
                    items: vec![VersionHistoryItem {
                        event_id: last_event_id,
                        version: 1,
                    }],
                }],
            },
        }
    }

    fn request() -> ExportWorkflowExecutionRequest {
        ExportWorkflowExecutionRequest {
            domain: "domain".into(),
            execution: Some(WorkflowExecution::new("wf", "")),
            ..Default::default()
        }
    }

    fn bad_message(error: CadenceError) -> String {
        match error {
            CadenceError::BadRequest(error) => error.message,
            other => panic!("expected BadRequest, got {other:?}"),
        }
    }

    async fn run(
        fake: &Fake,
        request: &ExportWorkflowExecutionRequest,
    ) -> Result<ExportWorkflowExecutionResponse, CadenceError> {
        export_workflow_execution(fake, request, "domain-id", "active", 4).await
    }

    #[test]
    fn checksum_is_crc32_ieee_little_endian() {
        // The standard CRC-32/IEEE check value.
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32_ieee(b""), 0);
    }

    #[tokio::test]
    async fn closed_workflow_exports_every_batch_with_raw_bytes_and_checksums() {
        let fake = Fake::new(state(false, 8, 0));
        let response = run(&fake, &request()).await.unwrap();
        assert_eq!(response.version, EXPORT_VERSION);
        assert!(response.next_page_token.is_empty());
        assert_eq!(
            response.execution,
            Some(WorkflowExecution::new("wf", "run"))
        );
        assert_eq!(response.history_batches.len(), 5);
        for (exported, original) in response.history_batches.iter().zip(history()) {
            assert_eq!(exported.data, original.data, "raw bytes are preserved");
            assert_eq!(exported.encoding_type, Some(EncodingType::ThriftRW));
            assert_eq!(
                exported.checksum,
                crc32_ieee(&original.data).to_le_bytes().to_vec()
            );
        }
    }

    #[tokio::test]
    async fn running_workflow_stops_at_last_stop_event() {
        // Events 1-8 exist; the decision started at 3 and the batch with event 8 is the last one.
        let fake = Fake::new(state(true, 8, 3));
        let response = run(&fake, &request()).await.unwrap();
        assert_eq!(response.history_batches.len(), 5);
        assert!(response.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn running_workflow_without_stop_event_is_rejected() {
        let mut fake = Fake::new(state(true, 2, 0));
        fake.blobs = vec![batch(vec![
            event(1, EventType::WorkflowExecutionStarted),
            event(2, EventType::DecisionTaskScheduled),
        ])];
        let error = run(&fake, &request()).await.unwrap_err();
        assert_eq!(
            bad_message(error),
            "The running workflow has no event that the export can stop at."
        );
    }

    #[tokio::test]
    async fn running_workflow_tail_read_not_found_falls_back_to_full_read() {
        // previous_started 9 is beyond the history, so the tail read finds no batch.
        let fake = Fake::new(state(true, 8, 9));
        let response = run(&fake, &request()).await.unwrap();
        assert_eq!(response.history_batches.len(), 5);
        let reads = fake.reads.lock().unwrap();
        assert_eq!(reads[0].min_event_id, 9);
        assert_eq!(reads[1].min_event_id, FIRST_EVENT_ID);
    }

    #[tokio::test]
    async fn tail_read_error_other_than_not_found_is_returned() {
        let mut fake = Fake::new(state(true, 8, 3));
        fake.read_error = Some("tail read failed".into());
        match run(&fake, &request()).await.unwrap_err() {
            CadenceError::Internal(error) => assert_eq!(error.message, "tail read failed"),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[tokio::test]
    async fn explicit_last_event_id_is_validated_and_applied() {
        let fake = Fake::new(state(false, 8, 0));
        for (last, message) in [
            (0, "LastEventID is out of range"),
            (9, "LastEventID is out of range"),
            (
                2,
                "LastEventID 2 must be a DecisionTaskStarted, DecisionTaskTimedOut, DecisionTaskFailed or workflow close event, got: DecisionTaskScheduled",
            ),
            (
                4,
                "LastEventID 4 must be the last event of a history batch, its batch ends at event 5",
            ),
        ] {
            let mut req = request();
            req.last_event_id = Some(last);
            assert_eq!(bad_message(run(&fake, &req).await.unwrap_err()), message);
        }
        // Event 3 ends its batch and is a DecisionTaskStarted event.
        let mut req = request();
        req.last_event_id = Some(3);
        let response = run(&fake, &req).await.unwrap();
        assert_eq!(response.history_batches.len(), 2);
        assert!(response.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn decision_task_completed_stop_event_suggests_started_event() {
        let error = check_export_last_event(&event(4, EventType::DecisionTaskCompleted))
            .unwrap_err();
        assert_eq!(
            bad_message(error),
            "LastEventID cannot be a DecisionTaskCompleted event: use the DecisionTaskStarted event ID 3"
        );
    }

    #[tokio::test]
    async fn zombie_run_is_not_exported() {
        let mut zombie = state(false, 8, 0);
        zombie.workflow_state = Some(WORKFLOW_STATE_ZOMBIE);
        let fake = Fake::new(zombie);
        assert_eq!(
            bad_message(run(&fake, &request()).await.unwrap_err()),
            "Cannot export a zombie workflow run."
        );
    }

    #[tokio::test]
    async fn pagination_token_round_trips_until_the_last_event() {
        let mut fake = Fake::new(state(false, 8, 0));
        fake.chunk = 2;
        let mut req = request();
        req.page_size = 2;
        let first = run(&fake, &req).await.unwrap();
        assert_eq!(first.history_batches.len(), 2);
        assert!(!first.next_page_token.is_empty());

        let mut seen = first.history_batches.len();
        let mut token = first.next_page_token;
        let mut pages = 1;
        while !token.is_empty() {
            let mut next = request();
            next.page_size = 2;
            next.next_page_token = token;
            let response = run(&fake, &next).await.unwrap();
            seen += response.history_batches.len();
            token = response.next_page_token;
            pages += 1;
        }
        assert_eq!(seen, 5);
        assert_eq!(pages, 3);
    }

    #[tokio::test]
    async fn stop_event_on_a_full_page_completes_the_export() {
        let mut fake = Fake::new(state(false, 8, 0));
        fake.chunk = 2;
        let mut req = request();
        req.page_size = 2;
        req.last_event_id = Some(3);
        let response = run(&fake, &req).await.unwrap();
        // The page is full and has a persistence token, but event 3 ends the export.
        assert_eq!(response.history_batches.len(), 2);
        assert!(response.next_page_token.is_empty());
    }

    #[tokio::test]
    async fn next_page_token_must_match_the_request() {
        let mut fake = Fake::new(state(false, 8, 0));
        fake.chunk = 2;
        let mut req = request();
        req.page_size = 2;
        let token = run(&fake, &req).await.unwrap().next_page_token;

        let with_token = |mutate: &dyn Fn(&mut ExportWorkflowExecutionRequest)| {
            let mut next = request();
            next.next_page_token = token.clone();
            mutate(&mut next);
            next
        };
        let cases: Vec<(ExportWorkflowExecutionRequest, &str)> = vec![
            (
                with_token(&|r| r.execution = Some(WorkflowExecution::new("other", ""))),
                ERR_NEXT_PAGE_TOKEN_WORKFLOW_ID,
            ),
            (
                with_token(&|r| r.execution = Some(WorkflowExecution::new("wf", "other-run"))),
                ERR_NEXT_PAGE_TOKEN_RUN_ID,
            ),
            (
                {
                    let mut r = request();
                    r.next_page_token = b"not json".to_vec();
                    r
                },
                ERR_NEXT_PAGE_TOKEN_INVALID,
            ),
        ];
        for (req, message) in cases {
            assert_eq!(bad_message(run(&fake, &req).await.unwrap_err()), message);
        }
        // Another domain or cluster must not be able to use the token.
        let req = with_token(&|_| {});
        assert_eq!(
            bad_message(
                export_workflow_execution(&fake, &req, "other-domain", "active", 4)
                    .await
                    .unwrap_err()
            ),
            ERR_NEXT_PAGE_TOKEN_DOMAIN
        );
        assert_eq!(
            bad_message(
                export_workflow_execution(&fake, &req, "domain-id", "standby", 4)
                    .await
                    .unwrap_err()
            ),
            ERR_TOKEN_OTHER_CLUSTER
        );
        // The matching run ID is accepted.
        let req = with_token(&|r| r.execution = Some(WorkflowExecution::new("wf", "run")));
        assert!(run(&fake, &req).await.is_ok());
    }

    #[tokio::test]
    async fn last_event_missing_from_the_history_is_reported() {
        // The token asks for an event beyond the stored batches.
        let mut fake = Fake::new(state(false, 8, 0));
        fake.blobs.truncate(3);
        let token = ExportContinuationToken {
            branch_token: Some(b"branch".to_vec()),
            max_event_id: 10,
            shard_id: 0,
            execution: Some(WorkflowExecution::new("wf", "run")),
            domain_id: "domain-id".into(),
            domain_name: "domain".into(),
            cluster_name: "active".into(),
            persistence_token: None,
        };
        let mut req = request();
        req.next_page_token = serde_json::to_vec(&token).unwrap();
        assert_eq!(
            bad_message(run(&fake, &req).await.unwrap_err()),
            "LastEventID 9 not found in the history"
        );
    }

    #[test]
    fn token_json_matches_go_field_names_and_byte_encoding() {
        let token = ExportContinuationToken {
            branch_token: Some(vec![1, 2]),
            max_event_id: 7,
            shard_id: 3,
            execution: Some(WorkflowExecution::new("wf", "run")),
            domain_id: "id".into(),
            domain_name: "name".into(),
            cluster_name: "c".into(),
            persistence_token: None,
        };
        let json: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&token).unwrap())
            .unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "branchToken": "AQI=",
                "maxEventID": 7,
                "shardID": 3,
                "execution": {"workflowId": "wf", "runId": "run"},
                "domainID": "id",
                "domainName": "name",
                "clusterName": "c",
                "persistenceToken": null,
            })
        );
        let decoded: ExportContinuationToken = serde_json::from_value(json).unwrap();
        assert_eq!(decoded, token);
    }
}
