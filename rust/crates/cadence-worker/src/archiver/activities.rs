//! Go `archiver/activities.go` and the `BootstrapContainer` of `client_worker.go`.

use std::sync::Arc;

use cadence_common::archiver::{
    ArchiveHistoryRequest, ArchiveVisibilityRequest, ArchiverError, ArchiverProvider,
    FilestoreWriterConfig, HistoryBatchSource,
};
use cadence_persistence::history_contract::{
    GoHistoryV2Store, HistoryBranchRange, HistoryBranchRequest, PersistenceError,
};
use cadence_persistence::history_reader::{
    read_history_branch, HistoryNodeStore, HistoryReadError, ReadHistoryBranchRequest,
};
use serde_json::Value;

use crate::archiver::request::{ArchiveRequest, CloseStatus};
use crate::archiver::util::convert_search_attributes_to_string;
use crate::archiver::workflow::{
    ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE, ERR_DELETE_NON_RETRIABLE, ERR_UPLOAD_NON_RETRIABLE,
};
use crate::sdk::activity::{ActivityFailure, ActivityOutput};

/// Go `BootstrapContainer` (the parts the activities use).
#[derive(Clone)]
pub struct BootstrapContainer {
    pub history_v2: Arc<dyn GoHistoryV2Store>,
    pub history_nodes: Option<Arc<dyn HistoryNodeStore>>,
    pub provider: Arc<ArchiverProvider>,
    /// Go `Config.AllowArchivingIncompleteHistory`.
    pub allow_incomplete: Arc<dyn Fn() -> bool + Send + Sync>,
    /// Go `BootstrapContainer.MetricsClient`.
    pub metrics: crate::metrics::Sink,
}

/// Go `cadence.NewCustomError(err.Error())`.
fn custom(reason: &str) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: reason.to_owned(),
        details: Vec::new(),
    }
}

/// Go `persistence.IsTransientError`.
fn is_transient(e: &PersistenceError) -> bool {
    matches!(
        e,
        PersistenceError::Internal(_)
            | PersistenceError::ServiceBusy(_)
            | PersistenceError::Timeout(_)
            | PersistenceError::DbUnavailable(_)
    )
}

fn decode_input(input: &[u8]) -> Result<ArchiveRequest, ActivityFailure> {
    crate::sdk::converter::decode(input).map_err(|e| ActivityFailure::generic(e.to_string()))
}

/// Go archivers wrap failures with the NonRetriableError option:
/// * filestore history: unless `persistence.IsTransientError` (only a
///   transient history read qualifies, tracked by `NodeBatchSource`);
/// * filestore visibility: always;
/// * cloud (s3/gstorage): unless the store error is retryable, which the
///   provider reports as `ArchiverError::Internal`.
fn is_retryable(e: &ArchiverError, uri: &str, transient_read: bool) -> bool {
    let file = cadence_common::archiver::parse_uri(uri)
        .map(|u| u.scheme == "file")
        .unwrap_or(false);
    match (file, transient_read) {
        (true, read) => read && matches!(e, ArchiverError::Internal(_)),
        (false, _) => matches!(e, ArchiverError::Internal(_)),
    }
}

/// Go `uploadHistoryActivity`.
pub async fn upload_history_activity(c: BootstrapContainer, input: Vec<u8>) -> ActivityOutput {
    let request = decode_input(&input)?;
    let sink = c.metrics.clone();
    let start = std::time::Instant::now();
    let r = upload_history(c, &request).await;
    activity_metrics(
        &*sink,
        SCOPE_UPLOAD_HISTORY,
        &request.domain_name,
        start,
        failed_with(&r, ERR_UPLOAD_NON_RETRIABLE),
    );
    r
}

/// Go deferred `sw.Stop()` + `ArchiverNonRetryableErrorCount` on the
/// non-retryable sentinel error.
fn activity_metrics(
    sink: &dyn cadence_service_core::matching_metrics::MetricSink,
    scope: &str,
    domain: &str,
    start: std::time::Instant,
    non_retryable: bool,
) {
    let d = start.elapsed();
    let dom = [("domain", domain)];
    crate::metrics::record_timer_tagged(
        sink,
        scope,
        crate::metrics::CADENCE_LATENCY,
        crate::metrics::CADENCE_LATENCY_HISTOGRAM,
        d,
        &dom,
    );
    if non_retryable {
        crate::metrics::inc_counter(
            sink,
            scope,
            crate::metrics::ARCHIVER_NON_RETRYABLE_ERROR_COUNT,
            &dom,
        );
    }
}

fn failed_with(r: &ActivityOutput, reason: &str) -> bool {
    matches!(r, Err(ActivityFailure::Failed { reason: got, .. }) if got == reason)
}

const SCOPE_UPLOAD_HISTORY: &str = "ArchiverUploadHistoryActivity";
const SCOPE_DELETE_HISTORY: &str = "ArchiverDeleteHistoryActivity";
const SCOPE_ARCHIVE_VISIBILITY: &str = "ArchiverArchiveVisibilityActivity";

async fn upload_history(c: BootstrapContainer, request: &ArchiveRequest) -> ActivityOutput {
    if let Err(e) = cadence_common::archiver::parse_uri(&request.uri) {
        eprintln!(
            "archiver: failed to get history archival uri {}: {e}",
            request.uri
        );
        return Err(custom(ERR_UPLOAD_NON_RETRIABLE));
    }
    let Some(nodes) = c.history_nodes.clone() else {
        eprintln!("archiver: failed to get history archiver: no history node store");
        return Err(custom(ERR_UPLOAD_NON_RETRIABLE));
    };
    let transient = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let source = NodeBatchSource {
        store: nodes,
        shard_id: request.shard_id as i32,
        allow_incomplete: (c.allow_incomplete)(),
        transient_read: transient.clone(),
    };
    let req = ArchiveHistoryRequest {
        domain_id: request.domain_id.clone(),
        domain_name: request.domain_name.clone(),
        workflow_id: request.workflow_id.clone(),
        run_id: request.run_id.clone(),
        branch_token: request.branch_token.clone().unwrap_or_default(),
        next_event_id: request.next_event_id,
        close_failover_version: request.close_failover_version,
    };
    let (provider, uri) = (c.provider.clone(), request.uri.clone());
    let result = tokio::task::spawn_blocking(move || {
        let cfg = FilestoreWriterConfig::new("0666", "0766")?;
        provider.archive_history(&uri, &req, &source, &cfg)
    })
    .await
    .map_err(|e| ActivityFailure::generic(e.to_string()))?;
    let transient_read = transient.load(std::sync::atomic::Ordering::SeqCst);
    match result {
        Ok(()) => Ok(None),
        Err(e) if is_retryable(&e, &request.uri, transient_read) => {
            eprintln!("archiver: got retryable error from history archiver: {e}");
            Err(custom(e.message()))
        }
        Err(e) => {
            eprintln!("archiver: got non-retryable error from history archiver: {e}");
            Err(custom(ERR_UPLOAD_NON_RETRIABLE))
        }
    }
}

/// Go `deleteHistoryActivity` (run as a local activity).
pub async fn delete_history_activity(
    c: &BootstrapContainer,
    request: &ArchiveRequest,
) -> Result<(), String> {
    let start = std::time::Instant::now();
    let r = delete_history(c, request).await;
    let non_retryable = matches!(&r, Err(e) if e == ERR_DELETE_NON_RETRIABLE);
    activity_metrics(
        &*c.metrics,
        SCOPE_DELETE_HISTORY,
        &request.domain_name,
        start,
        non_retryable,
    );
    r
}

async fn delete_history(c: &BootstrapContainer, request: &ArchiveRequest) -> Result<(), String> {
    let token = request.branch_token.clone().unwrap_or_default();
    let branch = match cadence_persistence::history_branch::decode(&token) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("archiver: failed to delete history events: {e}");
            return Err(ERR_DELETE_NON_RETRIABLE.to_owned());
        }
    };
    let req = HistoryBranchRequest {
        shard_id: request.shard_id as i32,
        tree_id: branch.tree_id,
        branch_id: branch.branch_id,
        ancestors: branch
            .ancestors
            .into_iter()
            .map(|r| HistoryBranchRange {
                branch_id: r.branch_id,
                begin_node_id: r.begin_node_id,
                end_node_id: r.end_node_id,
            })
            .collect(),
        ..Default::default()
    };
    match c.history_v2.delete_history_branch(req).await {
        Ok(()) => Ok(()),
        Err(e) => {
            eprintln!("archiver: failed to delete history events: {e}");
            if !is_transient(&e) {
                return Err(ERR_DELETE_NON_RETRIABLE.to_owned());
            }
            Err(e.to_string())
        }
    }
}

/// Go `types.WorkflowExecutionCloseStatus` ordinal.
fn close_status_ordinal(s: CloseStatus) -> i32 {
    match s {
        CloseStatus::Completed => 0,
        CloseStatus::Failed => 1,
        CloseStatus::Canceled => 2,
        CloseStatus::Terminated => 3,
        CloseStatus::ContinuedAsNew => 4,
        CloseStatus::TimedOut => 5,
    }
}

/// Go `archiveVisibilityActivity`.
pub async fn archive_visibility_activity(c: BootstrapContainer, input: Vec<u8>) -> ActivityOutput {
    let request = decode_input(&input)?;
    let sink = c.metrics.clone();
    let start = std::time::Instant::now();
    let r = archive_visibility(c, &request).await;
    activity_metrics(
        &*sink,
        SCOPE_ARCHIVE_VISIBILITY,
        &request.domain_name,
        start,
        failed_with(&r, ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE),
    );
    r
}

async fn archive_visibility(c: BootstrapContainer, request: &ArchiveRequest) -> ActivityOutput {
    if let Err(e) = cadence_common::archiver::parse_uri(&request.visibility_uri) {
        eprintln!(
            "archiver: failed to get visibility archival uri {}: {e}",
            request.visibility_uri
        );
        return Err(custom(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE));
    }
    let req = ArchiveVisibilityRequest {
        domain_id: request.domain_id.clone(),
        domain_name: request.domain_name.clone(),
        workflow_id: request.workflow_id.clone(),
        run_id: request.run_id.clone(),
        workflow_type_name: request.workflow_type_name.clone(),
        start_timestamp: request.start_timestamp,
        execution_timestamp: request.execution_timestamp,
        close_timestamp: request.close_timestamp,
        close_status: close_status_ordinal(request.close_status),
        history_length: request.history_length,
        memo: request.memo.as_ref().and_then(|m| m.fields.clone()),
        search_attributes: request
            .search_attributes
            .as_ref()
            .map(convert_search_attributes_to_string),
        history_archival_uri: request.uri.clone(),
    };
    let (provider, uri) = (c.provider.clone(), request.visibility_uri.clone());
    let result = tokio::task::spawn_blocking(move || {
        let cfg = FilestoreWriterConfig::new("0666", "0766")?;
        provider.archive_visibility(&uri, &req, &cfg)
    })
    .await
    .map_err(|e| ActivityFailure::generic(e.to_string()))?;
    match result {
        Ok(()) => Ok(None),
        Err(e) if is_retryable(&e, &request.visibility_uri, false) => {
            eprintln!("archiver: got retryable error from visibility archiver: {e}");
            Err(custom(e.message()))
        }
        Err(e) => {
            eprintln!("archiver: got non-retryable error from visibility archiver: {e}");
            Err(custom(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE))
        }
    }
}

/// Go `constants.EndEventID`.
const END_EVENT_ID: i64 = i64::MAX;
const HISTORY_PAGE_SIZE: i64 = cadence_common::archiver::HISTORY_PAGE_SIZE;
/// Go `archiver.ErrHistoryMutated`.
const ERR_HISTORY_MUTATED: &str = "history was mutated";

/// Go `archiver.HistoryIterator` over the history manager (same as the
/// History service's inline archival source).
struct NodeBatchSource {
    store: Arc<dyn HistoryNodeStore>,
    shard_id: i32,
    allow_incomplete: bool,
    /// Set when a read failed with a Go `persistence.IsTransientError` error.
    transient_read: Arc<std::sync::atomic::AtomicBool>,
}

fn map_read_err(e: HistoryReadError) -> ArchiverError {
    match e {
        HistoryReadError::EntityNotExists(m) => ArchiverError::EntityNotExists(m),
        HistoryReadError::InvalidRequest(m) => ArchiverError::BadRequest(m),
        e @ (HistoryReadError::Internal(_)
        | HistoryReadError::ServiceBusy(_)
        | HistoryReadError::Timeout(_)
        | HistoryReadError::DbUnavailable(_)) => ArchiverError::Internal(e.to_string()),
        e => ArchiverError::Other(e.to_string()),
    }
}

/// Go `persistence.IsTransientError`.
fn is_transient_read(e: &HistoryReadError) -> bool {
    matches!(
        e,
        HistoryReadError::Internal(_)
            | HistoryReadError::ServiceBusy(_)
            | HistoryReadError::Timeout(_)
            | HistoryReadError::DbUnavailable(_)
    )
}

fn to_batch(events: Vec<cadence_api::service_types::HistoryEvent>) -> Result<Value, ArchiverError> {
    cadence_api::enums::to_go_json_value(&cadence_api::service_types::History { events })
        .map(cadence_common::cloud_archiver::go_history_batch)
        .map_err(|e| ArchiverError::Other(e.to_string()))
}

impl HistoryBatchSource for NodeBatchSource {
    fn read_page(
        &self,
        request: &ArchiveHistoryRequest,
        first_event_id: i64,
    ) -> Result<Vec<Value>, ArchiverError> {
        let mut batches = Vec::new();
        let mut events = 0_i64;
        let mut token = Vec::new();
        loop {
            let req = ReadHistoryBranchRequest {
                branch_token: request.branch_token.clone(),
                min_event_id: first_event_id,
                max_event_id: END_EVENT_ID,
                page_size: HISTORY_PAGE_SIZE,
                next_page_token: token,
                shard_id: self.shard_id,
            };
            let resp = read_history_branch(self.store.as_ref(), &req).map_err(|e| {
                self.transient_read
                    .store(is_transient_read(&e), std::sync::atomic::Ordering::SeqCst);
                map_read_err(e)
            })?;
            for b in resp.batches.into_iter().filter(|b| !b.is_empty()) {
                events += b.len() as i64;
                batches.push(to_batch(b)?);
            }
            if events >= HISTORY_PAGE_SIZE || resp.next_page_token.is_empty() {
                return Ok(batches);
            }
            token = resp.next_page_token;
        }
    }

    fn archive_incomplete_history(&self) -> bool {
        self.allow_incomplete
    }

    fn read_all(
        &self,
        request: &ArchiveHistoryRequest,
    ) -> Result<Option<Vec<Value>>, ArchiverError> {
        let mut batches: Vec<Vec<cadence_api::service_types::HistoryEvent>> = Vec::new();
        let mut token = Vec::new();
        loop {
            let req = ReadHistoryBranchRequest {
                branch_token: request.branch_token.clone(),
                min_event_id: 1,
                max_event_id: END_EVENT_ID,
                page_size: HISTORY_PAGE_SIZE,
                next_page_token: token.clone(),
                shard_id: self.shard_id,
            };
            match read_history_branch(self.store.as_ref(), &req) {
                Ok(resp) => {
                    batches.extend(resp.batches.into_iter().filter(|b| !b.is_empty()));
                    if resp.next_page_token.is_empty() {
                        break;
                    }
                    token = resp.next_page_token;
                }
                Err(HistoryReadError::EntityNotExists(_)) if batches.is_empty() => return Ok(None),
                Err(HistoryReadError::EntityNotExists(_)) => break,
                Err(e) => return Err(map_read_err(e)),
            }
        }
        if batches.is_empty() {
            return Ok(None);
        }
        if !self.allow_incomplete {
            if let Some(last) = batches.last().and_then(|b| b.last()) {
                if last.version != request.close_failover_version
                    || last.event_id + 1 != request.next_event_id
                {
                    return Err(ArchiverError::Other(ERR_HISTORY_MUTATED.into()));
                }
            }
        }
        batches
            .into_iter()
            .map(to_batch)
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_status_ordinals_match_go() {
        assert_eq!(close_status_ordinal(CloseStatus::Completed), 0);
        assert_eq!(close_status_ordinal(CloseStatus::TimedOut), 5);
    }

    #[test]
    fn transient_errors_match_go() {
        assert!(is_transient(&PersistenceError::Timeout("t".into())));
        assert!(!is_transient(&PersistenceError::EntityNotExists(
            "n".into()
        )));
    }
}
