//! Go `FailoverWorkflowV2`, `RebalanceWorkflowV2` and the V2 activities
//! (`failover_workflow_v2.go`, `rebalance_workflow_v2.go`, `shared.go`).
//!
//! Go ranges over the domain's attribute-scope maps (random order); the Rust
//! `DomainView` keeps them in a `BTreeMap`, so they are visited sorted.

use crate::sdk::converter::null_as_default;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;
use std::time::Duration;

use cadence_proto::api as pb;
use serde::{Deserialize, Serialize};

use super::domain::{DomainStatus, DomainView};
use super::failover_v2::{
    failover_preferences_for_domain, DomainSnapshot, FailoverV2Params, DEFAULT_BATCH_SIZE_V2,
    DEFAULT_WAIT_BETWEEN_BATCH_SECONDS_V2,
};
use super::rebalance_v2::rebalance_preferences_for_domain;
use super::shared::{
    build_active_clusters_from_updates, clusters_touched_by_preferences, empty_as_null,
    failed_domain_names, failures_from_batch, is_eligible_for_failover, null_as_empty,
    success_domain_names, DomainFailoverFailure, DomainFailoverPreferences, DomainFailoverSuccess,
    FailoverActivityV2Params, FailoverActivityV2Result,
};
use super::workflow::{
    activity_to_workflow_error, fail, generic_workflow_error, get_all_domains,
    get_domains_activity_options, get_operator, timeout_type_name, validate_task_list_poller_info,
    FailoverContext, QueryResult, ERR_MSG_V2_NOT_DESTINATION_CLUSTER, PAUSE_SIGNAL, QUERY_TYPE,
    RESUME_SIGNAL, WORKFLOW_COMPLETED, WORKFLOW_INITIALIZED, WORKFLOW_PAUSED, WORKFLOW_RUNNING,
};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityError, ActivityOptions, RetryPolicy, SignalChannel, WorkflowContext, WorkflowError,
    WorkflowResult, REASON_GENERIC, REASON_PANIC,
};

pub const FAILOVER_WORKFLOW_V2_ID: &str = "cadence-failover-v2";
pub const REBALANCE_WORKFLOW_V2_ID: &str = "cadence-rebalance-v2";
pub const ERR_MSG_V2_PARAMS_NIL: &str = "params is nil";

/// Go `FailoverV2Result`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct FailoverV2Result {
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub success_domains: Vec<DomainFailoverSuccess>,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub failed_domains: Vec<DomainFailoverFailure>,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub snapshots: Vec<DomainSnapshot>,
}

/// Go `GetDomainsForFailoverV2Params`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct GetDomainsForFailoverV2Params {
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub source_clusters: Vec<String>,
    #[serde(deserialize_with = "null_as_default")]
    pub target_cluster: String,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub domains: Vec<String>,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub cluster_attributes: Vec<super::domain::ClusterAttribute>,
    #[serde(deserialize_with = "null_as_default")]
    pub skip_destination_cluster_check: bool,
}

/// Go `GetDomainsForFailoverV2Result`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct GetDomainsForFailoverV2Result {
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub preferences: Vec<DomainFailoverPreferences>,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub snapshots: Vec<DomainSnapshot>,
}

/// Go `RebalanceV2Params`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct RebalanceV2Params {
    #[serde(deserialize_with = "null_as_default")]
    pub batch_size: i64,
    #[serde(deserialize_with = "null_as_default")]
    pub wait_between_batch_seconds: i64,
}

/// Go `RebalanceV2Result`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct RebalanceV2Result {
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub success_domains: Vec<DomainFailoverSuccess>,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    pub failed_domains: Vec<DomainFailoverFailure>,
}

struct V2State {
    total: i64,
    success: Vec<DomainFailoverSuccess>,
    failed: Vec<DomainFailoverFailure>,
    state: &'static str,
}

fn none_if_empty(v: Vec<String>) -> Option<Vec<String>> {
    if v.is_empty() {
        None
    } else {
        Some(v)
    }
}

fn register_query(
    ctx: &WorkflowContext,
    st: &Rc<RefCell<V2State>>,
    target: String,
    source: String,
    operator: String,
) {
    let st = st.clone();
    ctx.set_query_handler(QUERY_TYPE, move |_| {
        let s = st.borrow();
        converter::encode(&QueryResult {
            total_domains: s.total,
            success: s.success.len() as i64,
            failed: s.failed.len() as i64,
            state: s.state.to_owned(),
            target_cluster: target.clone(),
            source_cluster: source.clone(),
            success_domains: none_if_empty(success_domain_names(&s.success)),
            failed_domains: none_if_empty(failed_domain_names(&s.failed)),
            operator: operator.clone(),
            ..Default::default()
        })
        .map_err(|e| e.to_string())
    });
}

/// Go `newPauseHandler` closure.
async fn check_pause(
    pause_ch: &SignalChannel,
    resume_ch: &SignalChannel,
    st: &Rc<RefCell<V2State>>,
) {
    if pause_ch.receive_async_raw().is_some() {
        st.borrow_mut().state = WORKFLOW_PAUSED;
        let _ = resume_ch.receive::<serde_json::Value>().await;
        // Go cleanupChannel.
        while pause_ch.receive_async_raw().is_some() {}
    }
    st.borrow_mut().state = WORKFLOW_RUNNING;
}

fn failover_v2_activity_options(batch_size: usize) -> ActivityOptions {
    let start_to_close = Duration::from_secs((batch_size.clamp(6, 60) as u64) * 10);
    ActivityOptions {
        schedule_to_start: Duration::from_secs(10),
        start_to_close,
        heartbeat: Duration::from_secs(60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(2),
            backoff_coefficient: 2.0,
            maximum_interval: Duration::from_secs(60),
            expiration_interval: start_to_close * 2,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go `processInBatches` with `executeFailoverBatch(skip)` and the pause handler.
async fn process_in_batches(
    ctx: &WorkflowContext,
    prefs: &[DomainFailoverPreferences],
    batch_size: i64,
    wait_between: Duration,
    st: &Rc<RefCell<V2State>>,
    skip_destination_cluster_check: bool,
) -> (Vec<DomainFailoverSuccess>, Vec<DomainFailoverFailure>) {
    let mut success = Vec::new();
    let mut failed = Vec::new();
    if prefs.is_empty() {
        return (success, failed);
    }
    let pause_ch = ctx.signal_channel(PAUSE_SIGNAL);
    let resume_ch = ctx.signal_channel(RESUME_SIGNAL);
    let batch_size = if batch_size <= 0 {
        prefs.len()
    } else {
        batch_size as usize
    };
    let total = prefs.len();
    let times = total.div_ceil(batch_size);
    for i in 0..times {
        check_pause(&pause_ch, &resume_ch, st).await;
        let end = ((i + 1) * batch_size).min(total);
        let batch = &prefs[i * batch_size..end];
        let params = FailoverActivityV2Params {
            domain_preferences: batch.to_vec(),
            skip_destination_cluster_check,
        };
        match ctx
            .execute_activity(
                super::FAILOVER_V2_ACTIVITY,
                &failover_v2_activity_options(batch.len()),
                &params,
            )
            .get::<FailoverActivityV2Result>()
            .await
        {
            Err(e) => failed.extend(failures_from_batch(batch, &batch_error_message(e))),
            Ok(r) => {
                success.extend(r.success_domains);
                failed.extend(r.failed_domains);
            }
        }
        if i != times - 1 {
            let _ = ctx.timer(wait_between).await;
        }
    }
    (success, failed)
}

/// The Go batch executor records the SDK error's Error() string for each domain.
fn batch_error_message(error: ActivityError) -> String {
    match error {
        ActivityError::Failed { reason, details } if reason == REASON_GENERIC => {
            String::from_utf8_lossy(&details).into_owned()
        }
        ActivityError::Failed { reason, details } if reason == REASON_PANIC => {
            converter::decode(&details).unwrap_or_default()
        }
        ActivityError::Failed { reason, .. } => reason,
        ActivityError::TimedOut(kind) => format!("TimeoutType: {}", timeout_type_name(kind)),
        ActivityError::Canceled => "CanceledError".into(),
        ActivityError::Invalid(message) => message,
    }
}

fn decode_param<T: serde::de::DeserializeOwned>(raw: &[u8]) -> Result<Option<T>, WorkflowError> {
    if raw.is_empty() {
        return Ok(None);
    }
    converter::decode::<Option<T>>(raw).map_err(|e| WorkflowError::generic(e.to_string()))
}

fn encode_result<T: Serialize>(v: &T) -> WorkflowResult {
    converter::encode(v)
        .map(Some)
        .map_err(|e| WorkflowError::generic(e.to_string()))
}

/// Go `FailoverWorkflowV2`.
pub async fn failover_workflow_v2(ctx: WorkflowContext, raw: Vec<u8>) -> WorkflowResult {
    let Some(mut params) = decode_param::<FailoverV2Params>(&raw)? else {
        return Err(generic_workflow_error(ERR_MSG_V2_PARAMS_NIL));
    };
    params.validate().map_err(generic_workflow_error)?;

    let st = Rc::new(RefCell::new(V2State {
        total: 0,
        success: Vec::new(),
        failed: Vec::new(),
        state: WORKFLOW_INITIALIZED,
    }));
    let operator = get_operator(&ctx.info().memo);
    register_query(
        &ctx,
        &st,
        params.target_cluster.clone(),
        params.source_clusters.join(","),
        operator,
    );

    let act_params = GetDomainsForFailoverV2Params {
        source_clusters: params.source_clusters.clone(),
        target_cluster: params.target_cluster.clone(),
        domains: params.domains.clone(),
        cluster_attributes: params.cluster_attributes.clone(),
        skip_destination_cluster_check: params.skip_destination_cluster_check,
    };
    let collected: GetDomainsForFailoverV2Result = ctx
        .execute_activity(
            super::GET_DOMAINS_FOR_FAILOVER_V2_ACTIVITY,
            &get_domains_activity_options(),
            &act_params,
        )
        .get()
        .await
        .map_err(activity_to_workflow_error)?;
    st.borrow_mut().total = collected.preferences.len() as i64;
    let snapshots = collected.snapshots;

    let wait = Duration::from_secs(params.wait_between_batch_seconds.max(0) as u64);
    let (s, f) = process_in_batches(
        &ctx,
        &collected.preferences,
        params.batch_size,
        wait,
        &st,
        params.skip_destination_cluster_check,
    )
    .await;
    let mut b = st.borrow_mut();
    b.success = s;
    b.failed = f;
    b.state = WORKFLOW_COMPLETED;
    encode_result(&FailoverV2Result {
        success_domains: b.success.clone(),
        failed_domains: b.failed.clone(),
        snapshots,
    })
}

/// Go `RebalanceWorkflowV2`.
pub async fn rebalance_workflow_v2(ctx: WorkflowContext, raw: Vec<u8>) -> WorkflowResult {
    let mut params = decode_param::<RebalanceV2Params>(&raw)?.unwrap_or_default();
    if params.batch_size <= 0 {
        params.batch_size = DEFAULT_BATCH_SIZE_V2;
    }
    if params.wait_between_batch_seconds <= 0 {
        params.wait_between_batch_seconds = DEFAULT_WAIT_BETWEEN_BATCH_SECONDS_V2;
    }
    let st = Rc::new(RefCell::new(V2State {
        total: 0,
        success: Vec::new(),
        failed: Vec::new(),
        state: WORKFLOW_INITIALIZED,
    }));
    let operator = get_operator(&ctx.info().memo);
    register_query(&ctx, &st, String::new(), String::new(), operator);

    let prefs: Option<Vec<DomainFailoverPreferences>> = ctx
        .execute_activity_args(
            super::GET_DOMAINS_FOR_REBALANCE_V2_ACTIVITY,
            &get_domains_activity_options(),
            &[],
        )
        .get()
        .await
        .map_err(activity_to_workflow_error)?;
    let prefs = prefs.unwrap_or_default();
    st.borrow_mut().total = prefs.len() as i64;

    let wait = Duration::from_secs(params.wait_between_batch_seconds.max(0) as u64);
    // Rebalance always opts out of the destination-cluster check (Go).
    let (s, f) = process_in_batches(&ctx, &prefs, params.batch_size, wait, &st, true).await;
    let mut b = st.borrow_mut();
    b.success = s;
    b.failed = f;
    b.state = WORKFLOW_COMPLETED;
    encode_result(&RebalanceV2Result {
        success_domains: b.success.clone(),
        failed_domains: b.failed.clone(),
    })
}

// ------------------------------------------------------------- activities

/// Go `*types.DescribeDomainResponse` -> the fields V2 planning reads. Proto
/// INVALID status is Go's nil status (`GetStatus()` = Registered).
pub fn domain_view(d: &pb::Domain) -> DomainView {
    let status = if d.status == pb::DomainStatus::Deprecated as i32 {
        DomainStatus::Deprecated
    } else if d.status == pb::DomainStatus::Deleted as i32 {
        DomainStatus::Deleted
    } else {
        DomainStatus::Registered
    };
    let active_clusters = d.active_clusters.as_ref().map(|ac| {
        ac.active_clusters_by_cluster_attribute
            .iter()
            .map(|(scope, s)| {
                let attrs: BTreeMap<String, String> = s
                    .cluster_attributes
                    .iter()
                    .map(|(n, i)| (n.clone(), i.active_cluster_name.clone()))
                    .collect();
                (scope.clone(), attrs)
            })
            .collect()
    });
    DomainView {
        name: d.name.clone(),
        status,
        is_global: d.is_global_domain,
        data: d.data.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        active_cluster_name: d.active_cluster_name.clone(),
        clusters: d.clusters.iter().map(|c| c.cluster_name.clone()).collect(),
        active_clusters,
    }
}

fn encode_output<T: Serialize>(v: &T) -> ActivityOutput {
    converter::encode(v)
        .map(Some)
        .map_err(|e| fail(e.to_string()))
}

/// Go `warnIfMissingPollers`.
async fn warn_if_missing_pollers(fc: &FailoverContext, prefs: &DomainFailoverPreferences) {
    for cluster in clusters_touched_by_preferences(prefs) {
        if let Err(e) = validate_task_list_poller_info(fc, &cluster, &prefs.domain_name).await {
            eprintln!(
                "domain has no active pollers in destination cluster; proceeding anyway domain={} targetCluster={cluster} error={e}",
                prefs.domain_name
            );
        }
    }
}

/// Go `GetDomainsForFailoverV2Activity`.
pub async fn get_domains_for_failover_v2_activity(
    fc: FailoverContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: GetDomainsForFailoverV2Params =
        converter::decode(&raw).map_err(|e| fail(e.to_string()))?;
    if !params.skip_destination_cluster_check && fc.current_cluster != params.target_cluster {
        let details: BTreeMap<&str, &str> = BTreeMap::from([
            ("currentCluster", fc.current_cluster.as_str()),
            ("targetCluster", params.target_cluster.as_str()),
        ]);
        return Err(ActivityFailure::Failed {
            reason: ERR_MSG_V2_NOT_DESTINATION_CLUSTER.to_owned(),
            details: converter::encode(&details).unwrap_or_default(),
        });
    }
    let domains = get_all_domains(&fc, &actx, Some(params.domains.as_slice())).await?;
    let mut result = GetDomainsForFailoverV2Result::default();
    for d in &domains {
        let view = domain_view(d);
        if !is_eligible_for_failover(Some(&view)) {
            continue;
        }
        let Some((prefs, snapshot)) = failover_preferences_for_domain(
            &view,
            &params.source_clusters,
            &params.target_cluster,
            &params.cluster_attributes,
        ) else {
            continue;
        };
        result.preferences.push(prefs);
        result.snapshots.push(snapshot);
    }
    encode_output(&result)
}

/// Go `GetDomainsForRebalanceV2Activity`.
pub async fn get_domains_for_rebalance_v2_activity(
    fc: FailoverContext,
    actx: ActivityContext,
    _raw: Vec<u8>,
) -> ActivityOutput {
    let domains = get_all_domains(&fc, &actx, None).await?;
    let mut res: Vec<DomainFailoverPreferences> = Vec::new();
    for d in &domains {
        match rebalance_preferences_for_domain(&domain_view(d)) {
            Err(e) => eprintln!(
                "skipping domain: no rebalance required domain={} error={e:?}",
                d.name
            ),
            Ok(prefs) => res.push(prefs),
        }
    }
    // Go returns a nil slice when nothing needs rebalancing.
    if res.is_empty() {
        return encode_output(&Option::<Vec<DomainFailoverPreferences>>::None);
    }
    encode_output(&res)
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct FailoverProgress {
    next_index: usize,
    #[serde(deserialize_with = "null_as_empty", serialize_with = "empty_as_null")]
    failed_domains: Vec<DomainFailoverFailure>,
}

impl FailoverProgress {
    fn from_heartbeat(details: Option<&[u8]>, domain_count: usize) -> Self {
        let Some(details) = details else {
            return Self::default();
        };
        if let Some(progress) = converter::decode::<Self>(details)
            .ok()
            .filter(|progress| progress.next_index <= domain_count)
        {
            return progress;
        }
        eprintln!("Failed to read failover progress, starting from the first domain");
        Self::default()
    }
}

/// Go `FailoverActivityV2` / `failoverDomains`.
pub async fn failover_activity_v2(
    fc: FailoverContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: FailoverActivityV2Params =
        converter::decode(&raw).map_err(|e| fail(e.to_string()))?;
    let prefs = &params.domain_preferences;
    let mut progress =
        FailoverProgress::from_heartbeat(actx.info.heartbeat_details.as_deref(), prefs.len());
    let failed_names: HashSet<&str> = progress
        .failed_domains
        .iter()
        .map(|failure| failure.domain_name.as_str())
        .collect();
    let mut success_domains: Vec<_> = prefs[..progress.next_index]
        .iter()
        .filter(|p| !failed_names.contains(p.domain_name.as_str()))
        .map(|p| DomainFailoverSuccess {
            domain_name: p.domain_name.clone(),
        })
        .collect();
    for (index, p) in prefs.iter().enumerate().skip(progress.next_index) {
        if actx.is_cancelled() {
            return Err(ActivityFailure::Canceled);
        }
        warn_if_missing_pollers(&fc, p).await;
        let mut req = pb::FailoverDomainRequest {
            domain_name: p.domain_name.clone(),
            skip_destination_cluster_check: params.skip_destination_cluster_check,
            ..Default::default()
        };
        if !p.target_cluster.is_empty() {
            req.domain_active_cluster_name = p.target_cluster.clone();
        }
        if !p.cluster_attribute_updates.is_empty() {
            let scopes = build_active_clusters_from_updates(&p.cluster_attribute_updates);
            let mut ac = pb::ActiveClusters::default();
            for (scope, attrs) in scopes {
                let entry = ac
                    .active_clusters_by_cluster_attribute
                    .entry(scope)
                    .or_default();
                for (name, cluster) in attrs {
                    entry.cluster_attributes.insert(
                        name,
                        pb::ActiveClusterInfo {
                            active_cluster_name: cluster,
                            failover_version: 0,
                        },
                    );
                }
            }
            req.active_clusters = Some(ac);
        }
        if p.failover_timeout_seconds > 0 {
            req.failover_timeout = Some(prost_types::Duration {
                seconds: i64::from(p.failover_timeout_seconds),
                nanos: 0,
            });
        }
        match fc
            .frontend
            .domain_api()
            .failover_domain(tonic::Request::new(req))
            .await
        {
            Err(error) => {
                // Learn about cancellation without advancing the retry cursor.
                let heartbeat = actx
                    .record_heartbeat(converter::encode(&progress).ok())
                    .await;
                if actx.is_cancelled()
                    || heartbeat.is_err_and(|status| status.code() == tonic::Code::NotFound)
                {
                    return Err(ActivityFailure::Canceled);
                }
                progress.failed_domains.push(DomainFailoverFailure {
                    domain_name: p.domain_name.clone(),
                    error: error.message().to_owned(),
                });
            }
            Ok(_) => success_domains.push(DomainFailoverSuccess {
                domain_name: p.domain_name.clone(),
            }),
        }
        progress.next_index = index + 1;
        let _ = actx
            .record_heartbeat(converter::encode(&progress).ok())
            .await;
        if actx.is_cancelled() {
            return Err(ActivityFailure::Canceled);
        }
    }
    encode_output(&FailoverActivityV2Result {
        success_domains,
        failed_domains: progress.failed_domains,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failover_progress_resumes_from_go_heartbeat() {
        let details =
            br#"{"NextIndex":2,"FailedDomains":[{"DomainName":"a","Error":"unavailable"}]}"#;
        let progress = FailoverProgress::from_heartbeat(Some(details), 3);
        assert_eq!(progress.next_index, 2);
        assert_eq!(progress.failed_domains[0].domain_name, "a");
        assert_eq!(
            FailoverProgress::from_heartbeat(Some(details), 1).next_index,
            0
        );
    }

    #[test]
    fn v2_timeout_scales_with_the_batch_and_stays_bounded() {
        for (batch_size, seconds) in [(1, 60), (7, 70), (75, 600)] {
            let options = failover_v2_activity_options(batch_size);
            assert_eq!(options.start_to_close, Duration::from_secs(seconds));
            assert_eq!(options.heartbeat, Duration::from_secs(60));
            assert_eq!(
                options.retry_policy.unwrap().expiration_interval,
                Duration::from_secs(2 * seconds)
            );
        }
    }

    #[test]
    fn v2_params_decode_go_json() {
        let p: FailoverV2Params = serde_json::from_str(
            r#"{"SourceClusters":["a"],"TargetCluster":"b","BatchSize":5,"WaitBetweenBatchSeconds":1,"Domains":null,"ClusterAttributes":[{"scope":"region","name":"us"}],"SkipDestinationClusterCheck":true}"#,
        )
        .unwrap();
        assert_eq!(p.source_clusters, vec!["a"]);
        assert_eq!(p.cluster_attributes[0].scope, "region");
        assert!(p.skip_destination_cluster_check);
    }

    #[test]
    fn v2_result_encodes_nil_slices_as_null() {
        let s = serde_json::to_string(&FailoverV2Result::default()).unwrap();
        assert_eq!(
            s,
            r#"{"SuccessDomains":null,"FailedDomains":null,"Snapshots":null}"#
        );
    }

    #[test]
    fn batch_errors_use_go_sdk_error_text() {
        assert_eq!(
            batch_error_message(ActivityError::Failed {
                reason: REASON_GENERIC.into(),
                details: b"frontend unavailable".to_vec(),
            }),
            "frontend unavailable"
        );
        assert_eq!(
            batch_error_message(ActivityError::Failed {
                reason: "custom failure".into(),
                details: b"ignored".to_vec(),
            }),
            "custom failure"
        );
        assert_eq!(
            batch_error_message(ActivityError::TimedOut(2)),
            "TimeoutType: SCHEDULE_TO_START"
        );
        assert_eq!(
            batch_error_message(ActivityError::Canceled),
            "CanceledError"
        );
    }

    #[test]
    fn domain_view_maps_proto_status_and_attributes() {
        let mut d = pb::Domain {
            name: "d".into(),
            status: pb::DomainStatus::Deleted as i32,
            ..Default::default()
        };
        assert_eq!(domain_view(&d).status, DomainStatus::Deleted);
        d.status = 0;
        assert_eq!(domain_view(&d).status, DomainStatus::Registered);
        let mut ac = pb::ActiveClusters::default();
        ac.active_clusters_by_cluster_attribute
            .entry("region".into())
            .or_default()
            .cluster_attributes
            .insert(
                "us".into(),
                pb::ActiveClusterInfo {
                    active_cluster_name: "a".into(),
                    failover_version: 0,
                },
            );
        d.active_clusters = Some(ac);
        assert_eq!(
            domain_view(&d).attribute_active_cluster("region", "us"),
            Some("a")
        );
    }
}
