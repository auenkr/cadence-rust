//! Go `esanalyzer` workflows, activities and starter (`analyzer.go`,
//! `workflow.go`, `domainWorkflowTypeCountWorkflow.go`), ES read mode.
//!
//! Go reads from ES (or from the OS client during OS migration), or from the
//! Pinot broker (`PinotClient::search_aggr`) when no ES client exists.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cadence_service_core::config::ElasticSearchConfig;
use serde::Deserialize;

use super::queries;
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};
use crate::sdk::core::{ActivityOptions, RetryPolicy, WorkflowContext, WorkflowResult};

/// Go `esAnalyzerWFID`.
pub const WORKFLOW_ID: &str = "cadence-sys-tl-esanalyzer";
/// Go `domainWFTypeCountWorkflowID`.
pub const DOMAIN_WF_TYPE_COUNT_WORKFLOW_ID: &str = "cadence-sys-tl-esanalyzer-domain-wf-type-count";
/// Go `startUpDelay`.
pub const START_UP_DELAY: Duration = Duration::from_secs(10);
const WORKFLOW_TYPES_AGG_KEY: &str = "wftypes";
const DOMAIN_TAG: &str = "domain";
const WORKFLOW_VERSION_TAG: &str = "workflowVersion";
const WORKFLOW_TYPE_TAG: &str = "workflowType";
const WORKFLOW_VERSION_COUNT_METRICS: &str = "workflow_version_count";
const WORKFLOW_TYPE_COUNT_METRICS: &str = "workflow_type_count";

/// Go `EsAggregateCount`.
#[derive(Debug, Default, Deserialize)]
pub struct EsAggregateCount {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub doc_count: i64,
}

/// Go `DomainWorkflowTypeCount`.
#[derive(Debug, Default, Deserialize)]
pub struct DomainWorkflowTypeCount {
    #[serde(default, rename = "buckets")]
    pub workflow_types: Vec<EsAggregateCount>,
}

/// Go `WorkflowVersionCount`.
#[derive(Debug, Default, Deserialize)]
pub struct WorkflowVersionCount {
    #[serde(default, rename = "buckets")]
    pub workflow_versions: Vec<EsAggregateCount>,
}

/// Go `WorkflowTypeCount` (embedded `EsAggregateCount` + `versions`).
#[derive(Debug, Default, Deserialize)]
pub struct WorkflowTypeCount {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub doc_count: i64,
    #[serde(default)]
    pub versions: WorkflowVersionCount,
}

/// Go `DomainWorkflowVersionCount`.
#[derive(Debug, Default, Deserialize)]
pub struct DomainWorkflowVersionCount {
    #[serde(default, rename = "buckets")]
    pub workflow_types: Vec<WorkflowTypeCount>,
}

/// Go `workflowActivityOptions`.
pub fn activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(60),
        start_to_close: Duration::from_secs(300),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(10),
            backoff_coefficient: 1.7,
            maximum_interval: Duration::from_secs(300),
            expiration_interval: Duration::from_secs(600),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go `Analyzer` state used by the activities.
#[derive(Clone)]
pub struct Analyzer {
    pub client: crate::client::CadenceClient,
    /// Go `domainCache` source: the persisted domain table. `None` (store
    /// unavailable) falls back to frontend DescribeDomain.
    pub domains: Option<
        std::sync::Arc<
            dyn cadence_persistence::matching_domain_metadata::DomainMetadataPersistence,
        >,
    >,
    pub http: reqwest::Client,
    /// ES (or OS fallback) config; `None` is Go's Pinot / no-client mode.
    pub es: Option<ElasticSearchConfig>,
    /// Go `pinotClient` (+ `pinotTableName` via `table_name`).
    pub pinot: Option<cadence_service_core::pinot::client::PinotClient>,
    pub dynamic: crate::dynconfig::WorkerDynamicConfig,
    pub metrics: crate::metrics::Sink,
}

impl Analyzer {
    /// Go `New`: ES client wins, then the Pinot client; neither selects the
    /// zero-value mode, which every switch treats like ES.
    pub fn read_mode(&self) -> queries::ReadMode {
        if self.es.is_none() && self.pinot.is_some() {
            queries::ReadMode::Pinot
        } else {
            queries::ReadMode::Es
        }
    }

    fn pinot_table(&self) -> String {
        self.pinot
            .as_ref()
            .map(|p| p.table_name().to_owned())
            .unwrap_or_default()
    }

    /// Go `pinotClient.SearchAggr`.
    async fn pinot_search_aggr(
        &self,
        query: String,
    ) -> Result<Vec<Vec<serde_json::Value>>, String> {
        let client = self.pinot.clone().ok_or("pinot client not configured")?;
        tokio::task::spawn_blocking(move || client.search_aggr(&query))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())
    }

    /// Go `emitWorkflowTypeCountMetricsPinot`.
    async fn emit_workflow_type_count_metrics_pinot(&self, domain: &str) -> Result<(), String> {
        let id = self.domain_id(domain).await?;
        let query = queries::domain_workflow_type_count_pinot_query(&self.pinot_table(), &id);
        let rows = self.pinot_search_aggr(query).await?;
        if rows.is_empty() {
            return Err(format!("aggregation failed for domain in Pinot: {domain}"));
        }
        let mut counts = Vec::new();
        for row in &rows {
            let wt = row.first().and_then(|v| v.as_str()).unwrap_or_default();
            let Some(c) = row.get(1).and_then(|v| v.as_f64()) else {
                return Err(format!(
                    "error parsing workflow count for workflow type {wt}"
                ));
            };
            counts.push((wt.to_owned(), c as i64));
        }
        for (wt, c) in counts {
            self.gauge(
                WORKFLOW_TYPE_COUNT_METRICS,
                &[(DOMAIN_TAG, domain), (WORKFLOW_TYPE_TAG, &wt)],
                c as f64,
            );
        }
        Ok(())
    }

    /// Go `queryWorkflowVersionsWithType`.
    async fn query_workflow_versions_with_type(
        &self,
        domain: &str,
        wf_type: &str,
    ) -> Result<Vec<(String, i64)>, String> {
        let id = self.domain_id(domain).await?;
        let query = queries::workflow_version_pinot_query(&self.pinot_table(), &id, wf_type);
        let rows = self.pinot_search_aggr(query).await?;
        let mut out = Vec::new();
        for row in &rows {
            let v = row.first().and_then(|v| v.as_str()).unwrap_or_default();
            let Some(c) = row.get(1).and_then(|v| v.as_f64()) else {
                return Err(format!(
                    "error parsing workflow count for cadence version {v}"
                ));
            };
            out.push((v.to_owned(), c as i64));
        }
        Ok(out)
    }

    /// Go `emitWorkflowVersionMetricsPinot`.
    async fn emit_workflow_version_metrics_pinot(&self, domain: &str) -> Result<(), String> {
        let id = self.domain_id(domain).await?;
        let query = queries::workflow_type_pinot_query(&self.pinot_table(), &id);
        let rows = self.pinot_search_aggr(query).await?;
        if rows.is_empty() {
            return Err(format!("aggregation failed for domain in Pinot: {domain}"));
        }
        let mut all = Vec::new();
        for row in &rows {
            let wt = row
                .first()
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned();
            if row.get(1).and_then(|v| v.as_f64()).is_none() {
                return Err(format!(
                    "error parsing workflow count for workflow type {wt}"
                ));
            }
            let versions = self
                .query_workflow_versions_with_type(domain, &wt)
                .await
                .map_err(|e| {
                    format!("error querying workflow versions for workflow type: {wt}: error: {e}")
                })?;
            all.push((wt, versions));
        }
        for (wt, versions) in &all {
            for (v, c) in versions {
                self.gauge(
                    WORKFLOW_VERSION_COUNT_METRICS,
                    &[
                        (DOMAIN_TAG, domain),
                        (WORKFLOW_VERSION_TAG, v),
                        (WORKFLOW_TYPE_TAG, wt),
                    ],
                    *c as f64,
                );
            }
        }
        Ok(())
    }

    /// Go `switch readMode` in `emitWorkflowVersionMetrics`.
    async fn emit_version_for_mode(&self, domain: &str) -> Result<(), String> {
        match self.read_mode() {
            queries::ReadMode::Pinot => self.emit_workflow_version_metrics_pinot(domain).await,
            queries::ReadMode::Es => self.emit_workflow_version_metrics_es(domain).await,
        }
    }

    /// Go `switch readMode` in `emitWorkflowTypeCountMetrics`.
    async fn emit_type_count_for_mode(&self, domain: &str) -> Result<(), String> {
        match self.read_mode() {
            queries::ReadMode::Pinot => self.emit_workflow_type_count_metrics_pinot(domain).await,
            queries::ReadMode::Es => self.emit_workflow_type_count_metrics_es(domain).await,
        }
    }

    fn paused(&self) -> bool {
        self.dynamic.bool("worker.ESAnalyzerPause", false)
    }

    /// Go `domainCache.GetDomain(name).GetInfo().ID`.
    async fn domain_id(&self, name: &str) -> Result<String, String> {
        if let Some(store) = self.domains.clone() {
            let name = name.to_owned();
            return tokio::task::spawn_blocking(move || store.get_domain(Some(&name), None))
                .await
                .map_err(|e| e.to_string())?
                .map(|d| d.info.uuid);
        }
        use cadence_proto::api::describe_domain_request::DescribeBy;
        let r = self
            .client
            .domain_api()
            .describe_domain(tonic::Request::new(
                cadence_proto::api::DescribeDomainRequest {
                    describe_by: Some(DescribeBy::Name(name.to_owned())),
                },
            ))
            .await
            .map_err(|s| s.message().to_owned())?;
        Ok(r.into_inner().domain.map(|d| d.id).unwrap_or_default())
    }

    /// Go `esClient.SearchRaw(ctx, visibilityIndexName, query)`; returns the
    /// `aggregations[wftypes]` value (or `None` when missing).
    async fn search_aggregation(&self, query: &str) -> Result<Option<serde_json::Value>, String> {
        let Some(cfg) = &self.es else {
            return Err("pinot read mode is not supported by the rust worker".into());
        };
        let index = cfg
            .indices
            .get("cadence-visibility")
            .cloned()
            .unwrap_or_default();
        let scheme = if cfg.url.scheme.is_empty() {
            "http"
        } else {
            cfg.url.scheme.as_str()
        };
        let url = format!(
            "{scheme}://{}{}/{index}/_search",
            cfg.url.host,
            cfg.url.path.trim_end_matches('/')
        );
        let mut req = self
            .http
            .post(url)
            .header("Content-Type", "application/json")
            .body(query.to_owned());
        if !cfg.username.is_empty() {
            req = req.basic_auth(&cfg.username, Some(&cfg.password));
        }
        for (k, v) in &cfg.custom_headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let resp = req.send().await.map_err(|e| e.to_string())?;
        let status = resp.status();
        let body: serde_json::Value = resp.json().await.map_err(|e| e.to_string())?;
        if !status.is_success() {
            return Err(format!("elasticsearch search failed: {status}: {body}"));
        }
        Ok(body
            .get("aggregations")
            .and_then(|a| a.get(WORKFLOW_TYPES_AGG_KEY))
            .cloned())
    }

    fn gauge(&self, name: &'static str, tags: &[(&str, &str)], value: f64) {
        use cadence_service_core::matching_metrics::{MetricEvent, MetricKind, MetricValue};
        let tags: BTreeMap<String, String> = tags
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        self.metrics.record(MetricEvent {
            name,
            kind: MetricKind::Gauge,
            value: MetricValue::Number(value),
            tags,
            histogram: None,
        });
    }

    /// Go `emitWorkflowVersionMetricsES`.
    async fn emit_workflow_version_metrics_es(&self, domain: &str) -> Result<(), String> {
        let id = self.domain_id(domain).await?;
        let agg = self
            .search_aggregation(&queries::workflow_version_es_query(&id))
            .await?
            .ok_or_else(|| format!("aggregation failed for domain in ES: {domain}"))?;
        let counts: DomainWorkflowVersionCount =
            serde_json::from_value(agg).map_err(|e| e.to_string())?;
        for wt in &counts.workflow_types {
            for v in &wt.versions.workflow_versions {
                self.gauge(
                    WORKFLOW_VERSION_COUNT_METRICS,
                    &[
                        (DOMAIN_TAG, domain),
                        (WORKFLOW_VERSION_TAG, &v.key),
                        (WORKFLOW_TYPE_TAG, &wt.key),
                    ],
                    v.doc_count as f64,
                );
            }
        }
        Ok(())
    }

    /// Go `emitWorkflowTypeCountMetricsES`.
    async fn emit_workflow_type_count_metrics_es(&self, domain: &str) -> Result<(), String> {
        let id = self.domain_id(domain).await?;
        let agg = self
            .search_aggregation(&queries::domain_workflow_type_count_es_query(&id))
            .await?
            .ok_or_else(|| format!("aggregation failed for domain in ES: {domain}"))?;
        let counts: DomainWorkflowTypeCount =
            serde_json::from_value(agg).map_err(|e| e.to_string())?;
        for wt in &counts.workflow_types {
            self.gauge(
                WORKFLOW_TYPE_COUNT_METRICS,
                &[(DOMAIN_TAG, domain), (WORKFLOW_TYPE_TAG, &wt.key)],
                wt.doc_count as f64,
            );
        }
        Ok(())
    }
}

/// Go shared loop of `emitWorkflowVersionMetrics` / `emitWorkflowTypeCountMetrics`:
/// errors only when every listed domain failed.
async fn for_each_domain<'a, F, Fut>(raw_domains: String, all_failed: &str, f: F) -> ActivityOutput
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>> + 'a,
{
    if raw_domains.is_empty() {
        return Ok(None);
    }
    let names: Vec<String> =
        serde_json::from_str(&raw_domains).map_err(|e| ActivityFailure::Failed {
            reason: e.to_string(),
            details: Vec::new(),
        })?;
    let mut failed = 0usize;
    for name in &names {
        if let Err(e) = f(name.clone()).await {
            eprintln!("esanalyzer: domain {name}: {e}");
            failed += 1;
        }
    }
    if failed == names.len() {
        return Err(ActivityFailure::Failed {
            reason: all_failed.to_owned(),
            details: Vec::new(),
        });
    }
    Ok(None)
}

/// Go `emitWorkflowVersionMetrics` activity.
pub async fn emit_workflow_version_metrics(
    a: Arc<Analyzer>,
    _ctx: ActivityContext,
    _raw: Vec<u8>,
) -> ActivityOutput {
    let domains = a
        .dynamic
        .string("worker.ESAnalyzerWorkflowVersionMetricDomains", "");
    let a2 = a.clone();
    for_each_domain(
        domains,
        "failed to emit workflow version metrics for all domains",
        move |d| {
            let a = a2.clone();
            async move { a.emit_version_for_mode(&d).await }
        },
    )
    .await
}

/// Go `emitWorkflowTypeCountMetrics` activity.
pub async fn emit_workflow_type_count_metrics(
    a: Arc<Analyzer>,
    _ctx: ActivityContext,
    _raw: Vec<u8>,
) -> ActivityOutput {
    let domains = a
        .dynamic
        .string("worker.ESAnalyzerWorkflowTypeMetricDomains", "");
    let a2 = a.clone();
    for_each_domain(
        domains,
        "failed to emit workflow type metrics for all domains",
        move |d| {
            let a = a2.clone();
            async move { a.emit_type_count_for_mode(&d).await }
        },
    )
    .await
}

/// Go `workflowFunc` / `emitWorkflowTypeCount`: skip when paused, otherwise
/// run the activity.
async fn run_activity(paused: bool, ctx: WorkflowContext, activity: &str) -> WorkflowResult {
    if paused {
        eprintln!("Skipping ESAnalyzer execution cycle since it was paused");
        return Ok(None);
    }
    ctx.execute_activity_args(activity, &activity_options(), &[])
        .await
        .map_err(crate::failovermanager::workflow::activity_to_workflow_error)?;
    Ok(None)
}

/// Register both workflows and activities (Go `initWorkflow` and
/// `initDomainWorkflowTypeCountWorkflow`).
pub fn register_sdk(
    workflows: &mut crate::sdk::registry::Registry,
    activities: &mut crate::sdk::activity::ActivityRegistry,
    a: Arc<Analyzer>,
) {
    let w = a.clone();
    workflows.register_workflow(super::WORKFLOW_TYPE, move |ctx, _raw| {
        run_activity(
            w.paused(),
            ctx,
            super::EMIT_WORKFLOW_VERSION_METRICS_ACTIVITY,
        )
    });
    let w = a.clone();
    workflows.register_workflow(
        super::DOMAIN_WORKFLOW_TYPE_COUNT_WORKFLOW,
        move |ctx, _raw| {
            run_activity(
                w.paused(),
                ctx,
                super::EMIT_DOMAIN_WORKFLOW_TYPE_COUNT_METRICS_ACTIVITY,
            )
        },
    );
    let x = a.clone();
    activities.register(
        super::EMIT_WORKFLOW_VERSION_METRICS_ACTIVITY,
        move |c, i| emit_workflow_version_metrics(x.clone(), c, i),
    );
    activities.register(
        super::EMIT_DOMAIN_WORKFLOW_TYPE_COUNT_METRICS_ACTIVITY,
        move |c, i| emit_workflow_type_count_metrics(a.clone(), c, i),
    );
}

/// Go `StartWorkflow` + `StartDomainWFTypeCountWorkflow`: start both crons
/// with retry; AlreadyStarted is success.
pub fn spawn_start(client: crate::client::CadenceClient) {
    for (id, wf_type, timeout, cron) in [
        (WORKFLOW_ID, super::WORKFLOW_TYPE, 600u64, "*/10 * * * *"),
        (
            DOMAIN_WF_TYPE_COUNT_WORKFLOW_ID,
            super::DOMAIN_WORKFLOW_TYPE_COUNT_WORKFLOW,
            300,
            "*/5 * * * *",
        ),
    ] {
        let opts = crate::scanner::StartOptions {
            workflow_id: id,
            task_list: super::TASK_LIST,
            execution_timeout_seconds: timeout,
            cron_schedule: cron,
            allow_duplicate: false,
        };
        let client = client.clone();
        tokio::spawn(async move {
            crate::workercommon::start_workflow_with_retry(START_UP_DELAY, || {
                let mut c = client.clone();
                let req = crate::scanner::start_request(&opts, wf_type, None);
                async move {
                    match c.start_workflow(req).await {
                        Ok(_) => Ok(()),
                        Err(s) if s.code() == tonic::Code::AlreadyExists => Ok(()),
                        Err(s) => {
                            eprintln!("failed to start {wf_type}: {s}");
                            Err(s)
                        }
                    }
                }
            })
            .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_go_aggregation_shapes() {
        let v: DomainWorkflowVersionCount = serde_json::from_str(
            r#"{"buckets":[{"key":"wf","doc_count":3,"versions":{"buckets":[{"key":"v1","doc_count":2}]}}]}"#,
        )
        .unwrap();
        assert_eq!(v.workflow_types[0].key, "wf");
        assert_eq!(
            v.workflow_types[0].versions.workflow_versions[0].doc_count,
            2
        );
        let t: DomainWorkflowTypeCount =
            serde_json::from_str(r#"{"buckets":[{"key":"wf","doc_count":7}]}"#).unwrap();
        assert_eq!(t.workflow_types[0].doc_count, 7);
    }

    #[test]
    fn go_activity_options() {
        let o = activity_options();
        assert_eq!(o.schedule_to_start, Duration::from_secs(60));
        let r = o.retry_policy.unwrap();
        assert_eq!(r.backoff_coefficient, 1.7);
        assert_eq!(r.expiration_interval, Duration::from_secs(600));
    }
}
