//! SQL-visibility-backed list operations of the production `WorkflowBackend`
//! (Go `visibilityManagerImpl` over `sqlVisibilityStore`).
#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cadence_api::enums::{WorkflowExecutionCloseStatus, WorkflowExecutionStatus};
use cadence_api::errors::CadenceError;
use cadence_api::service_types as st;
use cadence_api::types as ty;
use cadence_persistence::rate_limited::{PersistenceLimiter, PERSISTENCE_LIMIT_EXCEEDED};
use cadence_persistence::visibility_reader::{
    decode_memo, list_page, VisibilityError, VisibilityFilter, VisibilityRow, VisibilityStore,
};

use cadence_service_core::matching_metrics::{
    persistence_host_name, record_persistence_host_latency, record_persistence_manual_latency,
    HistogramSpec, MetricEvent, MetricKind, MetricSink, MetricValue,
};

use crate::workflow_backend::{bad_request, internal, to_json, ProductionBackend};

fn map_error(error: VisibilityError) -> CadenceError {
    match error {
        VisibilityError::EntityNotExists(m) => {
            CadenceError::EntityNotExists(cadence_api::errors::EntityNotExistsError::new(m))
        }
        VisibilityError::BadRequest(m) => bad_request(m),
        VisibilityError::PageToken(m) => CadenceError::Unknown(m),
        VisibilityError::Internal(m)
        | VisibilityError::Timeout(m)
        | VisibilityError::DbUnavailable(m) => internal(m),
        VisibilityError::ServiceBusy(m) => {
            CadenceError::ServiceBusy(cadence_api::errors::ServiceBusyError::new(m))
        }
    }
}

/// Go `p.ErrVisibilityOperationNotSupported`.
pub(crate) fn not_supported() -> CadenceError {
    bad_request("Operation is not supported")
}

/// Go `convertVisibilityWorkflowExecutionInfo` (visibility rows hold microseconds; Cadence API uses nanoseconds).
pub fn row_to_info(row: &VisibilityRow) -> st::WorkflowExecutionInfo {
    let execution_us = if row.execution_time_us == 0 {
        row.start_time_us
    } else {
        row.execution_time_us
    };
    // Go logs and continues when the memo cannot be decoded.
    let memo = decode_memo(&row.memo, &row.encoding).ok().flatten();
    let mut info = st::WorkflowExecutionInfo {
        execution: Some(ty::WorkflowExecution {
            workflow_id: row.workflow_id.clone(),
            run_id: row.run_id.clone(),
        }),
        workflow_type: Some(ty::WorkflowType {
            name: row.workflow_type_name.clone(),
        }),
        start_time: Some(row.start_time_us.saturating_mul(1000)),
        execution_time: Some(execution_us.saturating_mul(1000)),
        memo,
        task_list: Some(ty::TaskList::default()),
        is_cron: row.is_cron,
        cron_schedule: Some(String::new()),
        execution_status: Some(WorkflowExecutionStatus::Pending),
        ..Default::default()
    };
    if let Some(status) = row.close_status {
        info.close_time = row.close_time_us.map(|us| us.saturating_mul(1000));
        info.close_status = serde_json::from_value(serde_json::Value::from(status)).ok();
        info.history_length = row.history_length.unwrap_or(0);
    }
    info
}

fn str_field(value: &serde_json::Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn time_us(value: &serde_json::Value, key: &str) -> i64 {
    value
        .get(key)
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0)
        / 1000
}

/// Advanced-visibility (Elasticsearch/OpenSearch) read binding.
#[derive(Clone)]
pub struct EsBinding {
    pub store_name: &'static str,
    pub limiter: Option<Arc<PersistenceLimiter>>,
    pub es: Arc<crate::es_visibility::EsVisibility>,
    pub attrs: Arc<
        dyn Fn() -> std::collections::HashMap<String, cadence_api::enums::IndexedValueType>
            + Send
            + Sync,
    >,
    /// Go `system.readVisibilityStoreName` (per domain name, default `es`).
    pub read_store: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

pub(crate) fn admit_advanced_query(
    limiter: Option<&PersistenceLimiter>,
) -> Result<(), CadenceError> {
    if limiter.is_some_and(|limiter| !limiter.allow()) {
        return Err(map_error(VisibilityError::ServiceBusy(
            PERSISTENCE_LIMIT_EXCEEDED.into(),
        )));
    }
    Ok(())
}

/// Go `chooseVisibilityManagerForRead`: the first comma-separated store wins;
/// stores that are not available (anything but the configured ES/OpenSearch
/// store) fall back to the DB visibility manager. Returns true for ES.
pub fn read_store_selects_es(configured: &str) -> bool {
    let first = configured.split(',').next().unwrap_or_default();
    matches!(first.trim().to_lowercase().as_str(), "es" | "os")
}

impl ProductionBackend {
    /// The ES binding when this request's domain reads from advanced
    /// visibility, else `None` (DB visibility).
    fn es_for_read(&self, request: &serde_json::Value) -> Option<EsBinding> {
        let binding = self.es.as_ref()?;
        let domain = str_field(request, "domain").unwrap_or_default();
        read_store_selects_es(&(binding.read_store)(&domain)).then(|| binding.clone())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum EsOp {
    List,
    Scan,
    Count,
}

impl EsOp {
    fn name(self) -> &'static str {
        match self {
            Self::List => "ListWorkflowExecutions",
            Self::Scan => "ScanWorkflowExecutions",
            Self::Count => "CountWorkflowExecutions",
        }
    }
}

#[derive(Clone, Copy)]
enum QueryStore {
    Db,
    Elasticsearch,
    Pinot,
}

pub(crate) fn query_metric_rollup(name: &str) -> Option<&'static str> {
    match name {
        "elasticsearch_requests_per_domain" => Some("elasticsearch_requests"),
        "elasticsearch_latency_per_domain" => Some("elasticsearch_latency"),
        "elasticsearch_latency_per_domain_ns" => Some("elasticsearch_latency_ns"),
        "elasticsearch_errors_per_domain" => Some("elasticsearch_errors"),
        "elasticsearch_errors_bad_request_per_domain" => Some("elasticsearch_errors_bad_request"),
        "elasticsearch_errors_busy_per_domain" => Some("elasticsearch_errors_busy"),
        "pinot_requests_per_domain" => Some("pinot_requests"),
        "pinot_latency_per_domain" => Some("pinot_latency"),
        "pinot_latency_per_domain_ns" => Some("pinot_latency_ns"),
        "pinot_errors_per_domain" => Some("pinot_errors"),
        "pinot_errors_bad_request_per_domain" => Some("pinot_errors_bad_request"),
        "pinot_errors_busy_per_domain" => Some("pinot_errors_busy"),
        _ => None,
    }
}

struct QueryMetrics<'a> {
    sink: &'a dyn MetricSink,
    tags: BTreeMap<String, String>,
    requests: &'static str,
    latency: &'static str,
    histogram: &'static str,
    histogram_spec: HistogramSpec,
    bad_request: &'static str,
    busy: &'static str,
    errors: &'static str,
    store: QueryStore,
}

impl<'a> QueryMetrics<'a> {
    fn new(sink: &'a dyn MetricSink, op: EsOp, domain: &str, store: QueryStore) -> Self {
        let mut tags = BTreeMap::from([("operation".into(), op.name().into())]);
        let (requests, latency, histogram, histogram_spec, bad_request, busy, errors) = match store
        {
            QueryStore::Db => {
                tags.insert("is_retry".into(), "false".into());
                tags.insert("task_category".into(), "none".into());
                (
                    "persistence_requests",
                    "persistence_latency",
                    "persistence_latency_ns",
                    HistogramSpec::GoDefault1ms100s,
                    "persistence_errors_bad_request",
                    "persistence_errors_busy",
                    "persistence_errors",
                )
            }
            QueryStore::Elasticsearch => (
                "elasticsearch_requests_per_domain",
                "elasticsearch_latency_per_domain",
                "elasticsearch_latency_per_domain_ns",
                HistogramSpec::GoMid1ms24h,
                "elasticsearch_errors_bad_request_per_domain",
                "elasticsearch_errors_busy_per_domain",
                "elasticsearch_errors_per_domain",
            ),
            QueryStore::Pinot => (
                "pinot_requests_per_domain",
                "pinot_latency_per_domain",
                "pinot_latency_per_domain_ns",
                HistogramSpec::GoLow1ms100s,
                "pinot_errors_bad_request_per_domain",
                "pinot_errors_busy_per_domain",
                "pinot_errors_per_domain",
            ),
        };
        if !matches!(store, QueryStore::Db) {
            tags.insert("domain".into(), domain.into());
        }
        Self {
            sink,
            tags,
            requests,
            latency,
            histogram,
            histogram_spec,
            bad_request,
            busy,
            errors,
            store,
        }
    }

    fn record(
        &self,
        name: &'static str,
        kind: MetricKind,
        value: MetricValue,
        histogram: Option<HistogramSpec>,
    ) {
        self.sink.record(MetricEvent {
            name,
            kind,
            value,
            histogram,
            tags: self.tags.clone(),
        });
    }

    fn counter(&self, name: &'static str) {
        self.record(name, MetricKind::Counter, MetricValue::Count(1), None);
    }

    fn finish(&self, op: EsOp, elapsed: Duration, error: Option<&CadenceError>, manual: bool) {
        self.record(
            self.latency,
            MetricKind::Timer,
            MetricValue::Duration(elapsed),
            None,
        );
        self.record(
            self.histogram,
            MetricKind::Histogram,
            MetricValue::Duration(elapsed),
            Some(self.histogram_spec),
        );
        if matches!(self.store, QueryStore::Db) {
            let host = persistence_host_name();
            if !host.is_empty() {
                record_persistence_host_latency(self.sink, host, elapsed);
            }
            if manual {
                record_persistence_manual_latency(self.sink, op.name(), elapsed);
            }
        }
        match error {
            Some(CadenceError::BadRequest(_)) => {
                self.counter(self.bad_request);
                if !matches!(self.store, QueryStore::Db) {
                    self.counter(self.errors);
                }
            }
            Some(CadenceError::ServiceBusy(_)) => {
                self.counter(self.busy);
                self.counter(self.errors);
            }
            Some(_) => self.counter(self.errors),
            None => {}
        }
    }
}

pub(crate) fn map_query_error(e: crate::es_query::QueryError) -> CadenceError {
    match e {
        crate::es_query::QueryError::BadRequest(m) => bad_request(m),
        crate::es_query::QueryError::Internal(m) => internal(m),
    }
}

fn token_bytes(request: &serde_json::Value) -> Result<Vec<u8>, CadenceError> {
    match request.get("nextPageToken") {
        Some(v @ serde_json::Value::String(s)) if !s.is_empty() => {
            cadence_api::b64::deserialize_bytes(v.clone())
                .map_err(|e| bad_request(format!("invalid token: {e}")))
        }
        _ => Ok(Vec::new()),
    }
}

impl ProductionBackend {
    pub fn with_pinot_visibility(mut self, binding: crate::pinot_visibility::PinotBinding) -> Self {
        self.pinot = Some(binding);
        self
    }

    /// The Pinot binding when this request's domain reads from Pinot.
    fn pinot_for_read(
        &self,
        request: &serde_json::Value,
    ) -> Option<crate::pinot_visibility::PinotBinding> {
        let binding = self.pinot.as_ref()?;
        let domain = str_field(request, "domain").unwrap_or_default();
        binding.selected_for(&domain).then(|| binding.clone())
    }

    pub fn with_es_visibility(mut self, binding: EsBinding) -> Self {
        self.es = Some(binding);
        self
    }

    /// `ListWorkflowExecutions` / `ScanWorkflowExecutions` / `CountWorkflowExecutions`.
    pub(crate) async fn es_query_op(
        &self,
        request: &serde_json::Value,
        op: EsOp,
    ) -> Result<serde_json::Value, CadenceError> {
        let domain = str_field(request, "domain").unwrap_or_default();
        let config = if let Some(es) = &self.es {
            (es.read_store)(&domain)
        } else if let Some(pinot) = &self.pinot {
            (pinot.read_store)(&domain)
        } else {
            "db".into()
        };
        let mut stores = config
            .split(',')
            .map(|name| name.trim().to_ascii_lowercase());
        let primary = self
            .query_store(&stores.next().unwrap_or_default())
            .unwrap_or(QueryStore::Db);
        if let Some(shadow) = stores.next().and_then(|name| self.query_store(&name)) {
            let backend = self.clone();
            let request = request.clone();
            tokio::spawn(async move {
                let result = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    backend.query_store_op(&request, op, shadow),
                )
                .await;
                match result {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::error!(%error, "Visibility shadow query failed"),
                    Err(error) => tracing::error!(%error, "Visibility shadow query timed out"),
                }
            });
        }
        self.query_store_op(request, op, primary).await
    }

    fn query_store(&self, name: &str) -> Option<QueryStore> {
        match name {
            "db" if self.visibility.is_some() => Some(QueryStore::Db),
            "pinot" if self.pinot.is_some() => Some(QueryStore::Pinot),
            name if self.es.as_ref().is_some_and(|es| es.store_name == name) => {
                Some(QueryStore::Elasticsearch)
            }
            _ => None,
        }
    }

    async fn query_store_op(
        &self,
        request: &serde_json::Value,
        op: EsOp,
        store: QueryStore,
    ) -> Result<serde_json::Value, CadenceError> {
        let domain = request
            .get("domain")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let metrics = self
            .visibility_query_metrics
            .as_deref()
            .map(|sink| QueryMetrics::new(sink, op, domain, store));
        if let Some(metrics) = &metrics {
            metrics.counter(metrics.requests);
        }
        let begin = Instant::now();
        let result = match store {
            QueryStore::Db => self
                .visibility_store()
                .and_then(|store| store.admit_query().map_err(map_error))
                .and_then(|()| Err(not_supported())),
            QueryStore::Pinot => {
                self.pinot
                    .as_ref()
                    .expect("selected Pinot store")
                    .query_op(request, matches!(op, EsOp::Count))
                    .await
            }
            QueryStore::Elasticsearch => self.query_elasticsearch(request, op).await,
        };
        if let Some(metrics) = metrics {
            metrics.finish(
                op,
                begin.elapsed(),
                result.as_ref().err(),
                self.visibility_manual_latency,
            );
        }
        result
    }

    async fn query_elasticsearch(
        &self,
        request: &serde_json::Value,
        op: EsOp,
    ) -> Result<serde_json::Value, CadenceError> {
        let binding = self.es.clone().expect("selected Elasticsearch store");
        admit_advanced_query(binding.limiter.as_deref())?;
        let domain_id = str_field(request, "domainUUID").unwrap_or_default();
        let query = str_field(request, "query").unwrap_or_default();
        let page_size = request
            .get("pageSize")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let token = token_bytes(request)?;
        tokio::task::spawn_blocking(move || -> Result<serde_json::Value, CadenceError> {
            let attrs = (binding.attrs)();
            match op {
                EsOp::Count => {
                    let count = binding
                        .es
                        .count(&domain_id, &query)
                        .map_err(map_query_error)?;
                    to_json(&st::CountWorkflowExecutionsResponse { count })
                }
                EsOp::List | EsOp::Scan => {
                    let (executions, next_page_token) = if matches!(op, EsOp::List) {
                        let types = |n: &str| attrs.get(n).map(|t| t.value());
                        binding
                            .es
                            .list(&domain_id, &query, page_size, &token, &types)
                    } else {
                        binding.es.scan(&domain_id, &query, page_size, &token)
                    }
                    .map_err(map_query_error)?;
                    to_json(&st::ListWorkflowExecutionsResponse {
                        executions,
                        next_page_token,
                    })
                }
            }
        })
        .await
        .map_err(|e| internal(e.to_string()))?
    }

    /// ES-backed `ListOpen/ListClosed(+ByID/ByType/ByStatus)`.
    pub(crate) async fn es_open_closed(
        &self,
        request: &serde_json::Value,
        closed: bool,
    ) -> Result<serde_json::Value, CadenceError> {
        let Some(binding) = self.es_for_read(request) else {
            return Err(not_supported());
        };
        admit_advanced_query(binding.limiter.as_deref())?;
        let domain_id = str_field(request, "domainUUID").unwrap_or_default();
        let page_size = request
            .get("pageSize")
            .or_else(|| request.get("maximumPageSize"))
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let token = token_bytes(request)?;
        let earliest = request
            .get("earliestTime")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let latest = request
            .get("latestTime")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(i64::MAX);
        let (name, matcher) = {
            let status = request.get("status").filter(|v| !v.is_null());
            if closed {
                if let Some(v) = status {
                    let st: WorkflowExecutionCloseStatus = serde_json::from_value(v.clone())
                        .map_err(|e| bad_request(format!("invalid close status: {e}")))?;
                    (
                        "ListClosedWorkflowExecutionsByStatus",
                        Some(("CloseStatus".to_string(), serde_json::json!(st as i32))),
                    )
                } else if let Some(t) = str_field(request, "workflowTypeName") {
                    (
                        "ListClosedWorkflowExecutionsByType",
                        Some(("WorkflowType".to_string(), serde_json::json!(t))),
                    )
                } else if let Some(w) = str_field(request, "workflowId") {
                    (
                        "ListClosedWorkflowExecutionsByWorkflowID",
                        Some(("WorkflowID".to_string(), serde_json::json!(w))),
                    )
                } else {
                    ("ListClosedWorkflowExecutions", None)
                }
            } else if let Some(t) = str_field(request, "workflowTypeName") {
                (
                    "ListOpenWorkflowExecutionsByType",
                    Some(("WorkflowType".to_string(), serde_json::json!(t))),
                )
            } else if let Some(w) = str_field(request, "workflowId") {
                (
                    "ListOpenWorkflowExecutionsByWorkflowID",
                    Some(("WorkflowID".to_string(), serde_json::json!(w))),
                )
            } else {
                ("ListOpenWorkflowExecutions", None)
            }
        };
        let (executions, next_page_token) = tokio::task::spawn_blocking(move || {
            binding.es.list_open_closed(
                name, &domain_id, !closed, earliest, latest, page_size, &token, matcher,
            )
        })
        .await
        .map_err(|e| internal(e.to_string()))?
        .map_err(map_query_error)?;
        to_json(&st::ListOpenWorkflowExecutionsResponse {
            executions,
            next_page_token,
        })
    }

    pub fn with_visibility_store(mut self, store: Arc<dyn VisibilityStore>) -> Self {
        self.visibility = Some(store);
        self
    }

    fn visibility_store(&self) -> Result<&Arc<dyn VisibilityStore>, CadenceError> {
        self.visibility.as_ref().ok_or_else(not_supported)
    }

    pub fn with_list_sampler(mut self, sampler: Arc<ListSampler>) -> Self {
        self.list_sampler = Some(sampler);
        self
    }

    /// `ListOpenWorkflowExecutions` / `ListClosedWorkflowExecutions`.
    pub(crate) async fn list_visibility(
        &self,
        request: &serde_json::Value,
        closed: bool,
    ) -> Result<serde_json::Value, CadenceError> {
        if let Some(pinot) = self.pinot_for_read(request) {
            return pinot.open_closed(request, closed).await;
        }
        if self.es_for_read(request).is_some() {
            return self.es_open_closed(request, closed).await;
        }
        let store = self.visibility_store()?.clone();
        if let Some(sampler) = &self.list_sampler {
            let domain = str_field(request, "domain").unwrap_or_default();
            sampler.try_consume(&domain)?;
        }
        let close_status = match request.get("status") {
            Some(v) if !v.is_null() => {
                let status: WorkflowExecutionCloseStatus = serde_json::from_value(v.clone())
                    .map_err(|e| bad_request(format!("invalid close status: {e}")))?;
                Some(status as i32)
            }
            _ => None,
        };
        let filter = VisibilityFilter {
            domain_id: str_field(request, "domainUUID").unwrap_or_default(),
            closed,
            workflow_id: str_field(request, "workflowId"),
            workflow_type_name: str_field(request, "workflowTypeName"),
            close_status: if closed { close_status } else { None },
            page_size: request
                .get("pageSize")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
            ..Default::default()
        };
        let token = match request.get("nextPageToken") {
            Some(v @ serde_json::Value::String(s)) if !s.is_empty() => {
                cadence_api::b64::deserialize_bytes(v.clone())
                    .map_err(|e| bad_request(format!("invalid token: {e}")))?
            }
            _ => Vec::new(),
        };
        let earliest = time_us(request, "earliestTime");
        let latest = time_us(request, "latestTime");
        let page = tokio::task::spawn_blocking(move || {
            list_page(store.as_ref(), filter, &token, earliest, latest)
        })
        .await
        .map_err(|e| internal(e.to_string()))?
        .map_err(map_error)?;
        let response = st::ListOpenWorkflowExecutionsResponse {
            executions: page.rows.iter().map(row_to_info).collect(),
            next_page_token: page.next_page_token,
        };
        to_json(&response)
    }

    /// Go `GetClosedWorkflowExecution` (used by archival fallbacks).
    pub async fn get_closed_execution(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<st::WorkflowExecutionInfo, CadenceError> {
        let store = self.visibility_store()?.clone();
        let (d, w, r) = (
            domain_id.to_string(),
            workflow_id.to_string(),
            run_id.to_string(),
        );
        let row = tokio::task::spawn_blocking(move || store.get_closed_by_workflow(&d, &w, &r))
            .await
            .map_err(|e| internal(e.to_string()))?
            .map_err(map_error)?;
        let Some(mut row) = row else {
            return Err(CadenceError::EntityNotExists(
                cadence_api::errors::EntityNotExistsError::new(format!(
                    "Workflow execution not found.  WorkflowId: {workflow_id}, RunId: {run_id}"
                )),
            ));
        };
        row.workflow_id = workflow_id.to_string();
        row.run_id = run_id.to_string();
        Ok(row_to_info(&row))
    }
}

#[cfg(test)]
mod read_store_tests {
    use super::read_store_selects_es;

    #[test]
    fn first_store_decides_like_go_choose_visibility_manager() {
        assert!(read_store_selects_es("es"));
        assert!(read_store_selects_es(" ES , db"));
        assert!(read_store_selects_es("os"));
        assert!(!read_store_selects_es("db"));
        assert!(!read_store_selects_es("db,es"));
        // Unavailable stores fall back to DB visibility.
        assert!(!read_store_selects_es("pinot"));
        assert!(!read_store_selects_es(""));
    }
}

/// Go `persistence/wrappers/sampled` list limiter: when
/// `system.enableVisibilitySampling` is on, each domain gets a token bucket
/// of `frontend.visibilityListMaxQPS`; an empty bucket yields
/// `ServiceBusyError("Persistence Max QPS Reached for List Operations.")`.
pub struct ListSampler {
    enabled: Arc<dyn Fn() -> bool + Send + Sync>,
    buckets: cadence_common::priority_token_bucket::DomainToBucketMap,
}

impl ListSampler {
    pub fn new(
        enabled: Arc<dyn Fn() -> bool + Send + Sync>,
        qps: Arc<dyn Fn(&str) -> i64 + Send + Sync>,
    ) -> Self {
        Self {
            enabled,
            // Go numOfPriorityForList = 1, NewDomainToBucketMap / NewFullPriorityTokenBucket.
            buckets: cadence_common::priority_token_bucket::DomainToBucketMap::new(1, qps),
        }
    }

    pub fn try_consume(&self, domain: &str) -> Result<(), CadenceError> {
        if !(self.enabled)() {
            return Ok(());
        }
        let now = std::time::Instant::now();
        if self
            .buckets
            .get_rate_limiter(domain, now)
            .get_token_at(0, 1, now)
            .0
        {
            Ok(())
        } else {
            Err(CadenceError::ServiceBusy(
                cadence_api::errors::ServiceBusyError::new(
                    "Persistence Max QPS Reached for List Operations.",
                ),
            ))
        }
    }
}

#[cfg(test)]
mod solfix16_tests {
    use super::*;

    #[test]
    fn list_sampler_limits_per_domain_when_enabled() {
        let s = ListSampler::new(Arc::new(|| true), Arc::new(|_| 10));
        assert!(s.try_consume("a").is_ok());
        assert!(matches!(
            s.try_consume("a"),
            Err(CadenceError::ServiceBusy(_))
        ));
        assert!(s.try_consume("b").is_ok());
        let off = ListSampler::new(Arc::new(|| false), Arc::new(|_| 0));
        assert!(off.try_consume("a").is_ok());
    }
}

#[cfg(test)]
mod timestamp_handler_tests {
    use super::*;
    use cadence_service_core::workflow_api::{ApiFuture, CallerContext, WorkflowApi};
    use cadence_thrift::{FromThrift, ToThrift};

    #[test]
    fn store_query_metrics_match_go_error_counters_and_scope() {
        use cadence_service_core::matching_metrics::{
            with_go_metric_tags_and_rollups, RecordingMetricSink,
        };
        let sink = Arc::new(RecordingMetricSink::default());
        let exporter = with_go_metric_tags_and_rollups(sink.clone(), query_metric_rollup);
        let error = not_supported();
        let db = QueryMetrics::new(exporter.as_ref(), EsOp::Count, "domain", QueryStore::Db);
        db.counter(db.requests);
        db.finish(EsOp::Count, Duration::ZERO, Some(&error), false);
        let es = QueryMetrics::new(
            exporter.as_ref(),
            EsOp::Scan,
            "domain",
            QueryStore::Elasticsearch,
        );
        es.counter(es.requests);
        es.finish(EsOp::Scan, Duration::ZERO, Some(&error), false);
        let pinot = QueryMetrics::new(exporter.as_ref(), EsOp::Count, "domain", QueryStore::Pinot);
        pinot.finish(EsOp::Count, Duration::ZERO, None, false);

        let events = sink.events();
        let has = |name: &str| events.iter().any(|event| event.name == name);
        assert!(has("persistence_errors_bad_request"));
        assert!(!has("persistence_errors"));
        assert!(has("elasticsearch_errors_bad_request_per_domain"));
        assert!(has("elasticsearch_errors_per_domain"));
        let histogram = events
            .iter()
            .find(|event| event.name == "elasticsearch_latency_per_domain_ns")
            .unwrap();
        assert_eq!(histogram.tags["operation"], "ScanWorkflowExecutions");
        assert_eq!(histogram.tags["domain"], "domain");
        assert_eq!(histogram.histogram, Some(HistogramSpec::GoMid1ms24h));
        let pinot_rollup = events
            .iter()
            .find(|event| event.name == "pinot_latency_ns")
            .unwrap();
        assert_eq!(pinot_rollup.tags["operation"], "CountWorkflowExecutions");
        assert!(!pinot_rollup.tags.contains_key("domain"));
        assert_eq!(pinot_rollup.histogram, Some(HistogramSpec::GoLow1ms100s));
    }

    #[derive(Debug)]
    struct Rows;
    impl VisibilityStore for Rows {
        fn select(&self, filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>, VisibilityError> {
            Ok(vec![VisibilityRow {
                workflow_id: "workflow".into(),
                run_id: "run".into(),
                start_time_us: 1_700_000_000_123_456,
                execution_time_us: 1_700_000_001_234_567,
                close_time_us: filter.closed.then_some(1_700_000_002_345_678),
                close_status: filter.closed.then_some(0),
                ..Default::default()
            }])
        }
        fn get_closed(&self, _: &str, _: &str) -> Result<Option<VisibilityRow>, VisibilityError> {
            Ok(None)
        }
    }
    struct Domains;
    impl crate::handler_workflow::WorkflowDomainLookup for Domains {
        fn domain_id(&self, _: &str) -> Result<String, CadenceError> {
            Ok("domain-id".into())
        }
    }
    struct Api(crate::handler_workflow::Handler<ProductionBackend>);
    impl std::fmt::Debug for Api {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("visibility test API")
        }
    }
    impl WorkflowApi for Api {
        fn serves(&self, operation: &str) -> bool {
            matches!(
                operation,
                "ListOpenWorkflowExecutions" | "ListClosedWorkflowExecutions"
            )
        }
        fn call<'a>(
            &'a self,
            operation: &'a str,
            request: serde_json::Value,
            _: CallerContext,
        ) -> ApiFuture<'a> {
            Box::pin(self.0.dispatch(operation, request))
        }
    }
    #[tokio::test]
    async fn thrift_list_handler_returns_exact_nanosecond_timestamps() {
        use cadence_thrift::value::{Struct, Value};
        let handler = crate::handler_workflow::Handler::new(
            ProductionBackend::new("127.0.0.1:1".into(), "127.0.0.1:2".into())
                .with_visibility_store(Arc::new(Rows)),
        )
        .with_domain_lookup(Arc::new(Domains));
        let state = cadence_service_core::handlers::AppState {
            workflow_api: Some(Arc::new(Api(handler))),
            ..Default::default()
        };
        for closed in [false, true] {
            let request = st::ListOpenWorkflowExecutionsRequest {
                domain: "domain".into(),
                maximum_page_size: 10,
                start_time_filter: Some(st::StartTimeFilter {
                    earliest_time: Some(1),
                    latest_time: Some(i64::MAX),
                }),
                ..Default::default()
            };
            let body = Struct {
                fields: vec![(1, Value::Struct(request.to_thrift()))],
            };
            let operation = if closed {
                "ListClosedWorkflowExecutions"
            } else {
                "ListOpenWorkflowExecutions"
            };
            let (reply, error) = cadence_service_core::yarpc::dispatch(
                &state,
                operation,
                &body,
                std::time::Instant::now() + std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert!(error.is_none(), "{error:?}");
            let Some(Value::Struct(response)) = reply.get(0) else {
                panic!("missing response")
            };
            let response = st::ListOpenWorkflowExecutionsResponse::from_thrift(response).unwrap();
            let info = &response.executions[0];
            assert_eq!(info.start_time, Some(1_700_000_000_123_456_000));
            assert_eq!(info.execution_time, Some(1_700_000_001_234_567_000));
            assert_eq!(info.close_time, closed.then_some(1_700_000_002_345_678_000));
        }
    }
}
