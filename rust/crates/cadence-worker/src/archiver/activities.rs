//! Go `archiver/activities.go` and the `BootstrapContainer` of `client_worker.go`.

use std::sync::Arc;

use cadence_common::archiver::{
    filestore_archive_history, filestore_archive_visibility, parse_uri, ArchiveHistoryRequest,
    ArchiveVisibilityRequest, ArchiverError, FilestoreWriterConfig, HistoryBatchSource,
    FILESTORE_SCHEME, GCLOUD_SCHEME, S3_SCHEME,
};
use cadence_common::cloud_archiver::{
    gcs_archive_history, gcs_archive_visibility, is_history_mutated, s3_archive_history,
    s3_archive_visibility, ArchiveOptions, CloudBackends, HistoryIterator, ObjectStore,
    ERR_HISTORY_MUTATED, S3_ACCESS_POINT_SCHEME, TARGET_HISTORY_BLOB_SIZE,
};
use cadence_persistence::history_contract::{
    GoHistoryV2Store, HistoryBranchRange, HistoryBranchRequest, PersistenceError,
};
use cadence_persistence::history_reader::{
    read_history_branch, HistoryNodeStore, HistoryReadError, ReadHistoryBranchRequest,
};
use serde_json::Value;

use crate::archiver::progress::HeartbeatProgress;
use crate::archiver::request::{ArchiveRequest, CloseStatus};
use crate::archiver::util::convert_search_attributes_to_string;
use crate::archiver::workflow::{
    ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE, ERR_DELETE_NON_RETRIABLE, ERR_UPLOAD_NON_RETRIABLE,
};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};

/// Go `BootstrapContainer` (the parts the activities use).
#[derive(Clone)]
pub struct BootstrapContainer {
    pub history_v2: Arc<dyn GoHistoryV2Store>,
    pub history_nodes: Option<Arc<dyn HistoryNodeStore>>,
    pub history: ArchiveTargetConfig,
    pub visibility: ArchiveTargetConfig,
    /// Go `Config.AllowArchivingIncompleteHistory`.
    pub allow_incomplete: Arc<dyn Fn() -> bool + Send + Sync>,
    /// Go `BootstrapContainer.MetricsClient`.
    pub metrics: crate::metrics::Sink,
}

#[derive(Clone)]
pub struct ArchiveTargetConfig {
    pub filestore: Option<Result<FilestoreWriterConfig, ArchiverError>>,
    pub cloud: CloudBackends,
}

enum Backend<'a> {
    File(&'a FilestoreWriterConfig),
    S3(Arc<dyn ObjectStore>, &'a str),
    Gcs(Arc<dyn ObjectStore>),
}

impl ArchiveTargetConfig {
    fn backend(&self, scheme: &str) -> Result<Backend<'_>, ArchiverError> {
        let backend = match scheme {
            FILESTORE_SCHEME => self
                .filestore
                .as_ref()
                .map(|cfg| cfg.as_ref().map(Backend::File).map_err(Clone::clone)),
            S3_SCHEME | S3_ACCESS_POINT_SCHEME => self
                .cloud
                .s3_store()
                .map(|store| store.map(|store| Backend::S3(store, &self.cloud.s3_region))),
            GCLOUD_SCHEME => self.cloud.gcs_store().map(|store| store.map(Backend::Gcs)),
            _ => None,
        };
        backend.unwrap_or_else(|| {
            Err(ArchiverError::Other(format!(
                "no archiver configured for scheme {scheme:?}"
            )))
        })
    }
}

/// Go `cadence.NewCustomError(err.Error())`.
fn custom(reason: &str) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: reason.to_owned(),
        details: Vec::new(),
    }
}

/// Go `persistence.IsTransientError`.
fn delete_error_reason(error: PersistenceError) -> String {
    match error {
        PersistenceError::Internal(message)
        | PersistenceError::ServiceBusy(message)
        | PersistenceError::Timeout(message)
        | PersistenceError::DbUnavailable(message) => message,
        _ => ERR_DELETE_NON_RETRIABLE.to_owned(),
    }
}

fn decode_input(input: &[u8]) -> Result<ArchiveRequest, ActivityFailure> {
    crate::sdk::converter::decode(input).map_err(|e| ActivityFailure::generic(e.to_string()))
}

fn archive_options(sentinel: &'static str, metrics: crate::metrics::Sink) -> ArchiveOptions {
    ArchiveOptions {
        metrics: Arc::new(crate::metrics::CloudArchiveMetrics(metrics)),
        non_retriable_error: Some(Arc::new(move || ArchiverError::Other(sentinel.into()))),
        ..Default::default()
    }
}

fn non_retryable(reason: &str, error: ArchiverError) -> ArchiverError {
    eprintln!("archiver: {reason}: {error}");
    ArchiverError::Other(reason.into())
}

fn archive_result(result: Result<(), ArchiverError>) -> ActivityOutput {
    match result {
        Ok(()) => Ok(None),
        Err(e) => {
            eprintln!("archiver: archive failed: {e}");
            Err(custom(e.message()))
        }
    }
}

fn blocking_failure(error: tokio::task::JoinError) -> ActivityFailure {
    if error.is_panic() {
        std::panic::resume_unwind(error.into_panic());
    }
    ActivityFailure::generic(error.to_string())
}

/// Go `uploadHistoryActivity`.
pub async fn upload_history_activity(
    c: BootstrapContainer,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let request = decode_input(&input)?;
    let sink = c.metrics.clone();
    let start = std::time::Instant::now();
    let r = upload_history(c, ctx, &request).await;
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
    let domain = if domain.is_empty() {
        "_unknown_"
    } else {
        domain
    };
    let dom = [("domain", domain)];
    for domain in [domain, "all"] {
        crate::metrics::record_timer_tagged(
            sink,
            scope,
            crate::metrics::CADENCE_LATENCY,
            crate::metrics::CADENCE_LATENCY_HISTOGRAM,
            d,
            &[("domain", domain)],
        );
    }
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

async fn upload_history(
    c: BootstrapContainer,
    ctx: ActivityContext,
    request: &ArchiveRequest,
) -> ActivityOutput {
    let uri = parse_uri(&request.uri).map_err(|e| {
        eprintln!("archiver: failed to get history archival uri: {e}");
        custom(ERR_UPLOAD_NON_RETRIABLE)
    })?;
    let Some(nodes) = c.history_nodes.clone() else {
        eprintln!("archiver: failed to get history archiver: no history node store");
        return Err(custom(ERR_UPLOAD_NON_RETRIABLE));
    };
    let source = NodeBatchSource {
        store: nodes,
        activity: ctx.clone(),
        shard_id: request.shard_id as i32,
        allow_incomplete: c.allow_incomplete,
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
    let mut options = archive_options(ERR_UPLOAD_NON_RETRIABLE, c.metrics.clone());
    if uri.scheme != FILESTORE_SCHEME {
        options.progress_manager = Some(Arc::new(HeartbeatProgress::new(ctx, &uri.scheme)));
    }
    let result = tokio::task::spawn_blocking(move || {
        let backend = c
            .history
            .backend(&uri.scheme)
            .map_err(|e| non_retryable(ERR_UPLOAD_NON_RETRIABLE, e))?;
        match backend {
            Backend::File(cfg) => {
                filestore_archive_history(cfg, &uri, &req, &source).map_err(|e| match e {
                    e if e.is_transient() => e,
                    e => non_retryable(ERR_UPLOAD_NON_RETRIABLE, e),
                })
            }
            Backend::S3(store, region) => {
                s3_archive_history(store.as_ref(), region, &uri, &req, &source, &options)
            }
            Backend::Gcs(store) => {
                gcs_archive_history(store.as_ref(), &uri, &req, &source, &options)
            }
        }
    })
    .await
    .map_err(blocking_failure)?;
    archive_result(result)
}

/// Go also registers this activity for ordinary activity dispatch.
pub async fn delete_history_remote(c: BootstrapContainer, input: Vec<u8>) -> ActivityOutput {
    let request = decode_input(&input)?;
    delete_history_activity(&c, &request)
        .await
        .map(|()| None)
        .map_err(|reason| custom(&reason))
}

/// Go `deleteHistoryActivity` (normally run as a local activity).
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
            Err(delete_error_reason(e))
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
    let uri = parse_uri(&request.visibility_uri).map_err(|e| {
        eprintln!("archiver: failed to get visibility archival uri: {e}");
        custom(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE)
    })?;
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
        memo: request
            .memo
            .as_ref()
            .map(|m| m.fields.clone().unwrap_or_default()),
        search_attributes: Some(
            request
                .search_attributes
                .as_ref()
                .map(convert_search_attributes_to_string)
                .unwrap_or_default(),
        ),
        history_archival_uri: request.uri.clone(),
    };
    let options = archive_options(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE, c.metrics.clone());
    let result = tokio::task::spawn_blocking(move || {
        let backend = c
            .visibility
            .backend(&uri.scheme)
            .map_err(|e| non_retryable(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE, e))?;
        match backend {
            Backend::File(cfg) => filestore_archive_visibility(cfg, &uri, &req)
                .map_err(|e| non_retryable(ERR_ARCHIVE_VISIBILITY_NON_RETRIABLE, e)),
            Backend::S3(store, region) => {
                s3_archive_visibility(store.as_ref(), region, &uri, &req, &options)
            }
            Backend::Gcs(store) => gcs_archive_visibility(store.as_ref(), &uri, &req, &options),
        }
    })
    .await
    .map_err(blocking_failure)?;
    archive_result(result)
}

/// Go `constants.EndEventID`.
const END_EVENT_ID: i64 = i64::MAX;
const HISTORY_PAGE_SIZE: i64 = cadence_common::archiver::HISTORY_PAGE_SIZE;

/// Go `archiver.HistoryIterator` over the history manager (same as the
/// History service's inline archival source).
struct NodeBatchSource {
    store: Arc<dyn HistoryNodeStore>,
    activity: ActivityContext,
    shard_id: i32,
    allow_incomplete: Arc<dyn Fn() -> bool + Send + Sync>,
}

fn map_read_err(e: HistoryReadError) -> ArchiverError {
    match e {
        HistoryReadError::EntityNotExists(m) => ArchiverError::EntityNotExists(m),
        HistoryReadError::InvalidRequest(m) => ArchiverError::BadRequest(m),
        HistoryReadError::ServiceBusy(m) => ArchiverError::ServiceBusy(m),
        e @ (HistoryReadError::Internal(_)
        | HistoryReadError::Timeout(_)
        | HistoryReadError::DbUnavailable(_)) => ArchiverError::Internal(e.to_string()),
        e => ArchiverError::Other(e.to_string()),
    }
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
            let resp = read_history_branch(self.store.as_ref(), &req).map_err(map_read_err)?;
            for b in resp.batches.into_iter().filter(|b| !b.is_empty()) {
                events += b.len() as i64;
                batches.push(to_batch(b)?);
            }
            if events >= HISTORY_PAGE_SIZE || resp.next_page_token.is_empty() {
                if batches.is_empty() {
                    return Err(ArchiverError::EntityNotExists(
                        cadence_common::archiver::ERR_HISTORY_NOT_EXIST.into(),
                    ));
                }
                return Ok(batches);
            }
            token = resp.next_page_token;
        }
    }

    fn history_retry_remaining(&self) -> Option<std::time::Duration> {
        if self.activity.is_cancelled() {
            return Some(std::time::Duration::ZERO);
        }
        self.activity.remaining_time()
    }

    fn archive_incomplete_history(&self) -> bool {
        (self.allow_incomplete)()
    }

    fn read_all(
        &self,
        request: &ArchiveHistoryRequest,
    ) -> Result<Option<Vec<Value>>, ArchiverError> {
        let mut batches = Vec::new();
        let mut iter = HistoryIterator::new(request, self, TARGET_HISTORY_BLOB_SIZE);
        while iter.has_next() {
            let mut blob = match iter.next_blob_with_retry() {
                Ok(blob) => blob,
                Err(ArchiverError::EntityNotExists(_)) => return Ok(None),
                Err(e) => return Err(e),
            };
            let is_last = !iter.has_next();
            if let Value::Array(mut body) = blob["body"].take() {
                if is_history_mutated(request, &body, is_last) && !self.archive_incomplete_history()
                {
                    return Err(ArchiverError::Other(ERR_HISTORY_MUTATED.into()));
                }
                batches.append(&mut body);
            }
        }
        Ok(Some(batches))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_history_uses_go_custom_error_reasons() {
        let message = "delete interrupted";
        for error in [
            PersistenceError::Internal(message.to_owned()),
            PersistenceError::ServiceBusy(message.to_owned()),
            PersistenceError::Timeout(message.to_owned()),
            PersistenceError::DbUnavailable(message.to_owned()),
        ] {
            assert_eq!(delete_error_reason(error), message);
        }
        assert_eq!(delete_error_reason(PersistenceError::InvalidArgument(message.to_owned())), ERR_DELETE_NON_RETRIABLE);
    }

    #[test]
    fn cloud_archive_metrics_report_domain_and_aggregate_with_go_buckets() {
        use cadence_common::cloud_archiver::{metric, HISTORY_ARCHIVER_SCOPE};
        use cadence_service_core::matching_metrics::{
            go_value_histogram_bounds, HistogramSpec, MetricValue, RecordingMetricSink,
        };

        let sink = Arc::new(RecordingMetricSink::default());
        let opts = archive_options(ERR_UPLOAD_NON_RETRIABLE, sink.clone());
        opts.metrics.int_histogram(
            HISTORY_ARCHIVER_SCOPE,
            "demo",
            metric::HISTORY_BLOB_SIZE_HISTOGRAM,
            1024,
        );
        opts.metrics.inc_counter(
            HISTORY_ARCHIVER_SCOPE,
            "demo",
            metric::HISTORY_ARCHIVE_SUCCESS,
        );

        let events = sink.events();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].tags["domain"], "demo");
        assert_eq!(events[1].tags["domain"], "all");
        assert_eq!(events[2].name, metric::HISTORY_ARCHIVE_SUCCESS);
        assert_eq!(events[2].tags["domain"], "demo");
        for event in &events[..2] {
            assert_eq!(event.value, MetricValue::Count(1024));
            assert_eq!(event.histogram, Some(HistogramSpec::GoMid8B16MB));
            assert_eq!(event.tags["histogram_end"], "34359738368");
        }
        let buckets = go_value_histogram_bounds(HistogramSpec::GoMid8B16MB).unwrap();
        assert_eq!(&buckets[..6], &[0, 8, 9, 11, 13, 16]);
        assert_eq!(buckets.len(), 130);
        assert_eq!(buckets.last(), Some(&34_359_738_368));
    }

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
