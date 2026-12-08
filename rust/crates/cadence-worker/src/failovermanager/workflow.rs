//! Go `failovermanager/workflow.go` (FailoverWorkflow, GetDomainsActivity,
//! FailoverActivity) and `rebalance_workflow.go` (RebalanceWorkflow,
//! GetDomainsForRebalanceActivity).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

use cadence_proto::api as pb;
use serde::{Deserialize, Serialize};

use crate::client::CadenceClient;
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityError, ActivityOptions, RetryPolicy, WorkflowContext, WorkflowError, WorkflowResult,
    DEFAULT_VERSION, REASON_GENERIC, REASON_PANIC,
};

pub const FAILOVER_WORKFLOW_ID: &str = "cadence-failover-manager";
pub const REBALANCE_WORKFLOW_ID: &str = "cadence-rebalance-workflow";
pub const DRILL_WORKFLOW_ID: &str = "cadence-failover-manager-drill";

const DEFAULT_BATCH_FAILOVER_SIZE: i64 = 20;
const DEFAULT_BATCH_FAILOVER_WAIT_TIME_IN_SECONDS: i64 = 30;

pub const ERR_MSG_PARAMS_IS_NIL: &str = "params is nil";
pub const ERR_MSG_TARGET_CLUSTER_IS_EMPTY: &str = "targetCluster is empty";
pub const ERR_MSG_SOURCE_CLUSTER_IS_EMPTY: &str = "sourceCluster is empty";
pub const ERR_MSG_TARGET_CLUSTER_IS_SAME_AS_SOURCE: &str = "targetCluster is same as sourceCluster";
/// Go `errMsgV2NotDestinationCluster`.
pub const ERR_MSG_V2_NOT_DESTINATION_CLUSTER: &str = "failover must be run from the destination cluster (targetCluster); set skipDestinationClusterCheck to run it from elsewhere";

pub const QUERY_TYPE: &str = "state";
pub const PAUSE_SIGNAL: &str = "pause";
pub const RESUME_SIGNAL: &str = "resume";

pub const WORKFLOW_INITIALIZED: &str = "initialized";
pub const WORKFLOW_RUNNING: &str = "running";
pub const WORKFLOW_PAUSED: &str = "paused";
pub const WORKFLOW_COMPLETED: &str = "complete";
pub const WORKFLOW_ABORTED: &str = "aborted";

const UNKNOWN_OPERATOR: &str = "unknown";
/// Go `constants.MemoKeyForOperator`.
const MEMO_KEY_FOR_OPERATOR: &str = "operator";

const VERSION_ACTIVE_ACTIVE_CLUSTER_ATTRIBUTE_FAILOVER: &str =
    "active-active-cluster-attribute-failover";

/// Go `types.ClusterAttribute` (json `scope`/`name`, omitempty).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ClusterAttribute {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub scope: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
}

super::json::go_json_fields!(ClusterAttribute {
    "scope" => scope: scalar,
    "name" => name: scalar,
});

/// Go `ClusterAttributeRebalanceMap`.
pub type ClusterAttributeRebalanceMap = BTreeMap<String, BTreeMap<String, String>>;

/// Go `FailoverParams` (no JSON tags: exported field names).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct FailoverParams {
    #[serde(rename = "TargetCluster")]
    pub target_cluster: String,
    #[serde(rename = "SourceCluster")]
    pub source_cluster: String,
    #[serde(rename = "BatchFailoverSize")]
    pub batch_failover_size: i64,
    #[serde(rename = "BatchFailoverWaitTimeInSeconds")]
    pub batch_failover_wait_time_in_seconds: i64,
    #[serde(rename = "Domains")]
    pub domains: Option<Vec<String>>,
    /// Go `time.Duration` (nanoseconds).
    #[serde(rename = "DrillWaitTime")]
    pub drill_wait_time: i64,
    #[serde(rename = "GracefulFailoverTimeoutInSeconds")]
    pub graceful_failover_timeout_in_seconds: Option<i32>,
    #[serde(
        rename = "ClusterAttributeRebalanceMap",
        skip_serializing_if = "Option::is_none"
    )]
    pub cluster_attribute_rebalance_map: Option<ClusterAttributeRebalanceMap>,
    #[serde(rename = "ClusterAttributes", skip_serializing_if = "Option::is_none")]
    pub cluster_attributes: Option<Vec<ClusterAttribute>>,
}

super::json::go_json_fields!(FailoverParams {
    "TargetCluster" => target_cluster: scalar,
    "SourceCluster" => source_cluster: scalar,
    "BatchFailoverSize" => batch_failover_size: scalar,
    "BatchFailoverWaitTimeInSeconds" => batch_failover_wait_time_in_seconds: scalar,
    "Domains" => domains: optional_list,
    "DrillWaitTime" => drill_wait_time: scalar,
    "GracefulFailoverTimeoutInSeconds" => graceful_failover_timeout_in_seconds: pointer,
    "ClusterAttributeRebalanceMap" => cluster_attribute_rebalance_map: map,
    "ClusterAttributes" => cluster_attributes: optional_list,
});

/// Go `FailoverResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FailoverResult {
    #[serde(rename = "SuccessDomains")]
    pub success_domains: Option<Vec<String>>,
    #[serde(rename = "FailedDomains")]
    pub failed_domains: Option<Vec<String>>,
    #[serde(rename = "SuccessResetDomains")]
    pub success_reset_domains: Option<Vec<String>>,
    #[serde(rename = "FailedResetDomains")]
    pub failed_reset_domains: Option<Vec<String>>,
}

/// Go `GetDomainsActivityParams`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct GetDomainsActivityParams {
    #[serde(rename = "TargetCluster")]
    pub target_cluster: String,
    #[serde(rename = "SourceCluster")]
    pub source_cluster: String,
    #[serde(rename = "Domains")]
    pub domains: Option<Vec<String>>,
    #[serde(rename = "ClusterAttributes")]
    pub cluster_attributes: Option<Vec<ClusterAttribute>>,
}

super::json::go_json_fields!(GetDomainsActivityParams {
    "TargetCluster" => target_cluster: scalar,
    "SourceCluster" => source_cluster: scalar,
    "Domains" => domains: optional_list,
    "ClusterAttributes" => cluster_attributes: optional_list,
});

/// Go `FailoverActivityParams`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct FailoverActivityParams {
    #[serde(rename = "Domains")]
    pub domains: Option<Vec<String>>,
    #[serde(rename = "TargetCluster")]
    pub target_cluster: String,
    #[serde(rename = "GracefulFailoverTimeoutInSeconds")]
    pub graceful_failover_timeout_in_seconds: Option<i32>,
    #[serde(rename = "ClusterAttributes")]
    pub cluster_attributes: Option<Vec<ClusterAttribute>>,
}

super::json::go_json_fields!(FailoverActivityParams {
    "Domains" => domains: optional_list,
    "TargetCluster" => target_cluster: scalar,
    "GracefulFailoverTimeoutInSeconds" => graceful_failover_timeout_in_seconds: pointer,
    "ClusterAttributes" => cluster_attributes: optional_list,
});

/// Go `FailoverActivityResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FailoverActivityResult {
    #[serde(rename = "SuccessDomains")]
    pub success_domains: Option<Vec<String>>,
    #[serde(rename = "FailedDomains")]
    pub failed_domains: Option<Vec<String>>,
}

/// Go `QueryResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryResult {
    #[serde(rename = "TotalDomains")]
    pub total_domains: i64,
    #[serde(rename = "Success")]
    pub success: i64,
    #[serde(rename = "Failed")]
    pub failed: i64,
    #[serde(rename = "State")]
    pub state: String,
    #[serde(rename = "TargetCluster")]
    pub target_cluster: String,
    #[serde(rename = "SourceCluster")]
    pub source_cluster: String,
    #[serde(rename = "SuccessDomains")]
    pub success_domains: Option<Vec<String>>,
    #[serde(rename = "FailedDomains")]
    pub failed_domains: Option<Vec<String>>,
    #[serde(rename = "SuccessResetDomains")]
    pub success_reset_domains: Option<Vec<String>>,
    #[serde(rename = "FailedResetDomains")]
    pub failed_reset_domains: Option<Vec<String>>,
    #[serde(rename = "Operator")]
    pub operator: String,
}

/// Go `RebalanceParams`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RebalanceParams {
    #[serde(rename = "BatchFailoverSize")]
    pub batch_failover_size: i64,
    #[serde(rename = "BatchFailoverWaitTimeInSeconds")]
    pub batch_failover_wait_time_in_seconds: i64,
}

super::json::go_json_fields!(RebalanceParams {
    "BatchFailoverSize" => batch_failover_size: scalar,
    "BatchFailoverWaitTimeInSeconds" => batch_failover_wait_time_in_seconds: scalar,
});

/// Go `RebalanceResult`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RebalanceResult {
    #[serde(rename = "SuccessDomains")]
    pub success_domains: Vec<String>,
    #[serde(rename = "FailedDomains")]
    pub failed_domains: Vec<String>,
}

/// Go `DomainRebalanceData`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct DomainRebalanceData {
    #[serde(rename = "DomainName")]
    pub domain_name: String,
    #[serde(rename = "PreferredCluster")]
    pub preferred_cluster: String,
}

super::json::go_json_fields!(DomainRebalanceData {
    "DomainName" => domain_name: scalar,
    "PreferredCluster" => preferred_cluster: scalar,
});

fn push_all(dst: &mut Option<Vec<String>>, src: &[String]) {
    if !src.is_empty() {
        dst.get_or_insert_with(Vec::new).extend_from_slice(src);
    }
}

fn len_of(v: &Option<Vec<String>>) -> i64 {
    v.as_ref().map_or(0, |v| v.len() as i64)
}

/// Go `getGetDomainsActivityOptions`.
pub fn get_domains_activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(10),
        start_to_close: Duration::from_secs(60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(2),
            backoff_coefficient: 2.0,
            maximum_interval: Duration::from_secs(60),
            expiration_interval: Duration::from_secs(600),
            non_retriable_error_reasons: vec![
                ERR_MSG_PARAMS_IS_NIL.into(),
                ERR_MSG_TARGET_CLUSTER_IS_EMPTY.into(),
                ERR_MSG_SOURCE_CLUSTER_IS_EMPTY.into(),
                ERR_MSG_TARGET_CLUSTER_IS_SAME_AS_SOURCE.into(),
                ERR_MSG_V2_NOT_DESTINATION_CLUSTER.into(),
            ],
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go `getFailoverActivityOptions`.
pub fn failover_activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(10),
        start_to_close: Duration::from_secs(10),
        ..Default::default()
    }
}

/// Go `validateTargetAndSourceCluster`.
pub fn validate_target_and_source_cluster(target: &str, source: &str) -> Result<(), &'static str> {
    if target.is_empty() {
        return Err(ERR_MSG_TARGET_CLUSTER_IS_EMPTY);
    }
    if source.is_empty() {
        return Err(ERR_MSG_SOURCE_CLUSTER_IS_EMPTY);
    }
    if source == target {
        return Err(ERR_MSG_TARGET_CLUSTER_IS_SAME_AS_SOURCE);
    }
    Ok(())
}

/// Go `validateParams`.
pub fn validate_params(params: Option<&mut FailoverParams>) -> Result<(), &'static str> {
    let Some(params) = params else {
        return Err(ERR_MSG_PARAMS_IS_NIL);
    };
    if params.batch_failover_size <= 0 {
        params.batch_failover_size = DEFAULT_BATCH_FAILOVER_SIZE;
    }
    if params.batch_failover_wait_time_in_seconds <= 0 {
        params.batch_failover_wait_time_in_seconds = DEFAULT_BATCH_FAILOVER_WAIT_TIME_IN_SECONDS;
    }
    validate_target_and_source_cluster(&params.target_cluster, &params.source_cluster)
}

/// Go `getOperator`.
pub fn get_operator(memo: &BTreeMap<String, Vec<u8>>) -> String {
    match memo.get(MEMO_KEY_FOR_OPERATOR) {
        None => UNKNOWN_OPERATOR.to_owned(),
        Some(bytes) => serde_json::from_slice::<Option<String>>(bytes)
            .map(Option::unwrap_or_default)
            .unwrap_or_else(|_| UNKNOWN_OPERATOR.to_owned()),
    }
}

pub(super) fn decode_input<T: serde::de::DeserializeOwned>(
    raw: &[u8],
) -> Result<Option<T>, WorkflowError> {
    converter::decode::<Option<T>>(raw).map_err(|e| WorkflowError::generic(e.to_string()))
}

fn encode_result<T: Serialize>(v: &T) -> WorkflowResult {
    converter::encode(v)
        .map(Some)
        .map_err(|e| WorkflowError::generic(e.to_string()))
}

#[derive(Default)]
struct FailoverState {
    failed: Option<Vec<String>>,
    success: Option<Vec<String>>,
    success_reset: Option<Vec<String>>,
    failed_reset: Option<Vec<String>>,
    total: i64,
    state: &'static str,
}

/// Go `FailoverWorkflow`.
pub async fn failover_workflow(ctx: WorkflowContext, raw: Vec<u8>) -> WorkflowResult {
    let mut params = decode_input::<FailoverParams>(&raw)?;
    validate_params(params.as_mut()).map_err(generic_workflow_error)?;
    let params = params.expect("validated");

    let st = Rc::new(RefCell::new(FailoverState {
        state: WORKFLOW_INITIALIZED,
        ..Default::default()
    }));
    let operator = get_operator(&ctx.info().memo);
    {
        let st = st.clone();
        let target = params.target_cluster.clone();
        let source = params.source_cluster.clone();
        ctx.set_query_handler(QUERY_TYPE, move |_| {
            let s = st.borrow();
            converter::encode(&QueryResult {
                total_domains: s.total,
                success: len_of(&s.success),
                failed: len_of(&s.failed),
                state: s.state.to_owned(),
                target_cluster: target.clone(),
                source_cluster: source.clone(),
                success_domains: s.success.clone(),
                failed_domains: s.failed.clone(),
                success_reset_domains: s.success_reset.clone(),
                failed_reset_domains: s.failed_reset.clone(),
                operator: operator.clone(),
            })
            .map_err(|e| e.to_string())
        });
    }

    let mut get_domains_params = GetDomainsActivityParams {
        target_cluster: params.target_cluster.clone(),
        source_cluster: params.source_cluster.clone(),
        domains: params.domains.clone(),
        cluster_attributes: None,
    };
    let wf_version = ctx.get_version(
        VERSION_ACTIVE_ACTIVE_CLUSTER_ATTRIBUTE_FAILOVER,
        DEFAULT_VERSION,
        1,
    )?;
    if wf_version >= 1 {
        get_domains_params.cluster_attributes = params.cluster_attributes.clone();
    }
    let domains: Option<Vec<String>> = ctx
        .execute_activity(
            super::GET_DOMAINS_ACTIVITY,
            &get_domains_activity_options(),
            &get_domains_params,
        )
        .get()
        .await
        .map_err(activity_to_workflow_error)?;
    let domains = domains.unwrap_or_default();
    st.borrow_mut().total = domains.len() as i64;

    let pause_ch = ctx.signal_channel(PAUSE_SIGNAL);
    let resume_ch = ctx.signal_channel(RESUME_SIGNAL);

    let (s, f) = failover_domains_by_batch(
        &ctx,
        &domains,
        &params,
        Some((&pause_ch, &resume_ch, &st)),
        false,
    )
    .await?;
    {
        let mut b = st.borrow_mut();
        b.success = s;
        b.failed = f;
    }

    if params.drill_wait_time == 0 {
        let mut b = st.borrow_mut();
        b.state = WORKFLOW_COMPLETED;
        return encode_result(&FailoverResult {
            success_domains: b.success.clone(),
            failed_domains: b.failed.clone(),
            ..Default::default()
        });
    }

    let _ = ctx
        .timer(Duration::from_nanos(params.drill_wait_time.max(0) as u64))
        .await;
    let (s, f) = failover_domains_by_batch(
        &ctx,
        &domains,
        &params,
        Some((&pause_ch, &resume_ch, &st)),
        true,
    )
    .await?;
    let mut b = st.borrow_mut();
    b.success_reset = s;
    b.failed_reset = f;
    b.state = WORKFLOW_COMPLETED;
    encode_result(&FailoverResult {
        success_domains: b.success.clone(),
        failed_domains: b.failed.clone(),
        success_reset_domains: b.success_reset.clone(),
        failed_reset_domains: b.failed_reset.clone(),
    })
}

/// Go returns the activity error itself from the workflow.
pub(crate) fn activity_to_workflow_error(e: ActivityError) -> WorkflowError {
    match e {
        ActivityError::Failed { reason, details } => WorkflowError::Failed { reason, details },
        ActivityError::Canceled => WorkflowError::Canceled,
        ActivityError::TimedOut(kind) => WorkflowError::Failed {
            reason: format!("cadenceInternal:Timeout {}", timeout_type_name(kind)),
            details: Vec::new(),
        },
        ActivityError::Invalid(message) => generic_workflow_error(message),
    }
}

pub(crate) fn timeout_type_name(kind: i32) -> String {
    match kind {
        1 => "START_TO_CLOSE".into(),
        2 => "SCHEDULE_TO_START".into(),
        3 => "SCHEDULE_TO_CLOSE".into(),
        4 => "HEARTBEAT".into(),
        _ => format!("TimeoutType({})", i64::from(kind) - 1),
    }
}

pub(crate) fn generic_workflow_error(message: impl AsRef<str>) -> WorkflowError {
    WorkflowError::Failed {
        reason: REASON_GENERIC.to_owned(),
        details: message.as_ref().as_bytes().to_vec(),
    }
}

type PauseHandler<'a> = (
    &'a crate::sdk::core::SignalChannel,
    &'a crate::sdk::core::SignalChannel,
    &'a Rc<RefCell<FailoverState>>,
);

/// Go `checkPauseSignal` closure of `FailoverWorkflow`.
async fn check_pause_signal(h: PauseHandler<'_>) {
    let (pause_ch, resume_ch, st) = h;
    let should_pause = pause_ch.receive_async_raw().is_some();
    if should_pause {
        st.borrow_mut().state = WORKFLOW_PAUSED;
        let _ = resume_ch.receive::<serde_json::Value>().await;
        // Go cleanupChannel.
        while pause_ch.receive_async_raw().is_some() {}
    }
    st.borrow_mut().state = WORKFLOW_RUNNING;
}

/// Go `failoverDomainsByBatch`. `pause` is `None` for the rebalance no-op handler.
async fn failover_domains_by_batch(
    ctx: &WorkflowContext,
    domains: &[String],
    params: &FailoverParams,
    pause: Option<PauseHandler<'_>>,
    reverse_failover: bool,
) -> Result<(Option<Vec<String>>, Option<Vec<String>>), WorkflowError> {
    let mut success: Option<Vec<String>> = None;
    let mut failed: Option<Vec<String>> = None;
    let total = domains.len() as i64;
    let batch_size = params.batch_failover_size;
    let times = total / batch_size + 1;
    let ao = failover_activity_options();
    let target_cluster = if reverse_failover {
        &params.source_cluster
    } else {
        &params.target_cluster
    };
    for i in 0..times {
        if let Some(h) = pause {
            check_pause_signal(h).await;
        }
        let v = ctx.get_version(
            VERSION_ACTIVE_ACTIVE_CLUSTER_ATTRIBUTE_FAILOVER,
            DEFAULT_VERSION,
            1,
        )?;
        let lo = (i * batch_size) as usize;
        let hi = ((i + 1) * batch_size).min(total) as usize;
        let batch = domains[lo..hi].to_vec();
        let mut ap = FailoverActivityParams {
            domains: Some(batch.clone()),
            target_cluster: target_cluster.clone(),
            graceful_failover_timeout_in_seconds: params.graceful_failover_timeout_in_seconds,
            cluster_attributes: None,
        };
        if v >= 1 {
            ap.cluster_attributes = params.cluster_attributes.clone();
        }
        match ctx
            .execute_activity(super::FAILOVER_ACTIVITY, &ao, &ap)
            .get::<FailoverActivityResult>()
            .await
        {
            Err(_) => push_all(&mut failed, &batch),
            Ok(r) => {
                push_all(
                    &mut success,
                    r.success_domains.as_deref().unwrap_or_default(),
                );
                push_all(&mut failed, r.failed_domains.as_deref().unwrap_or_default());
            }
        }
        if i != times - 1 {
            let _ = ctx
                .timer(Duration::from_secs(
                    params.batch_failover_wait_time_in_seconds.max(0) as u64,
                ))
                .await;
        }
    }
    Ok((success, failed))
}

/// Go `RebalanceWorkflow`.
pub async fn rebalance_workflow(ctx: WorkflowContext, raw: Vec<u8>) -> WorkflowResult {
    let params = decode_input::<RebalanceParams>(&raw)?;
    ctx.observe_replay_activity(super::FAILOVER_ACTIVITY);
    let domain_data: Option<Vec<Option<DomainRebalanceData>>> = ctx
        .execute_activity_args(
            super::GET_REBALANCE_DOMAINS_ACTIVITY,
            &get_domains_activity_options(),
            &[],
        )
        .get()
        .await
        .map_err(activity_to_workflow_error)?;
    let domain_data: Vec<DomainRebalanceData> = domain_data
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .collect();
    let mut per_cluster = get_domains_by_cluster(&domain_data);

    let mut result = RebalanceResult::default();
    while !per_cluster.is_empty() {
        let params = params.as_ref().ok_or_else(|| {
            WorkflowError::DecisionTaskFailed(NIL_PARAMS_PANIC.to_owned())
        })?;
        // Go's map traversal can start with any cluster. Honor the recorded
        // choice on replay and use a stable order when scheduling new work.
        let recorded = ctx
            .replay_activity_input()
            .and_then(|raw| converter::decode::<FailoverActivityParams>(&raw).ok());
        let (cluster, domains) = recorded
            .and_then(|p| per_cluster.remove_entry(&p.target_cluster))
            .or_else(|| per_cluster.pop_first())
            .expect("at least one cluster remains");
        let fp = FailoverParams {
            target_cluster: cluster,
            batch_failover_size: params.batch_failover_size,
            batch_failover_wait_time_in_seconds: params.batch_failover_wait_time_in_seconds,
            ..Default::default()
        };
        let (s, f) = failover_domains_by_batch(&ctx, &domains, &fp, None, false).await?;
        result.success_domains.extend(s.unwrap_or_default());
        result.failed_domains.extend(f.unwrap_or_default());
    }
    encode_result(&result)
}

/// Go `getDomainsByCluster`.
pub fn get_domains_by_cluster(data: &[DomainRebalanceData]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for d in data {
        out.entry(d.preferred_cluster.clone())
            .or_default()
            .push(d.domain_name.clone());
    }
    out
}

// ------------------------------------------------------------- activities

/// Go `FailoverManager` as the activity background context.
#[derive(Clone)]
pub struct FailoverContext {
    pub frontend: CadenceClient,
    pub current_cluster: String,
    /// Remote clusters' frontend endpoints (Go `clientBean` remote clients).
    pub remote_frontends: HashMap<String, String>,
}

impl FailoverContext {
    /// Go `getRemoteClient`: the bean holds a client for every cluster,
    /// including the current one.
    fn remote_client(&self, cluster: &str) -> Result<CadenceClient, String> {
        if cluster == self.current_cluster {
            return Ok(self.frontend.clone());
        }
        let Some(ep) = self.remote_frontends.get(cluster) else {
            return Err(format!(
                "unknown cluster name: {cluster} with given cluster client map"
            ));
        };
        CadenceClient::connect_lazy(ep).map_err(|e| e.to_string())
    }
}

fn domain_data(d: &pb::Domain) -> &HashMap<String, String> {
    &d.data
}

/// Go `isDomainFailoverManagedByCadence`.
fn is_managed_by_cadence(d: &pb::Domain) -> bool {
    domain_data(d)
        .get(super::shared::DOMAIN_DATA_KEY_FOR_MANAGED_FAILOVER)
        .is_some_and(|v| v.trim().to_lowercase() == "true")
}

const STATUS_REGISTERED: i32 = pb::DomainStatus::Registered as i32;
const STATUS_DEPRECATED: i32 = pb::DomainStatus::Deprecated as i32;
const STATUS_DELETED: i32 = pb::DomainStatus::Deleted as i32;

/// Go `shouldFailover`.
pub fn should_failover(d: &pb::Domain, source: &str, filter: &[ClusterAttribute]) -> bool {
    if !d.is_global_domain || !is_managed_by_cadence(d) {
        return false;
    }
    if d.status == STATUS_DEPRECATED || d.status == STATUS_DELETED {
        return false;
    }
    if d.active_cluster_name == source {
        return true;
    }
    if let Some(ac) = &d.active_clusters {
        for attr in filter {
            if attr.scope.is_empty() || attr.name.is_empty() {
                continue;
            }
            let info = ac
                .active_clusters_by_cluster_attribute
                .get(&attr.scope)
                .and_then(|s| s.cluster_attributes.get(&attr.name));
            if info.is_some_and(|i| i.active_cluster_name == source) {
                return true;
            }
        }
    }
    false
}

/// Go `getPreferredClusterName`.
fn preferred_cluster(d: &pb::Domain) -> String {
    domain_data(d)
        .get(super::domain::DOMAIN_DATA_KEY_FOR_PREFERRED_CLUSTER)
        .cloned()
        .unwrap_or_default()
}

/// Go `shouldAllowRebalance` (v1). Proto INVALID maps to Go's nil status,
/// whose `GetStatus()` is `DomainStatusRegistered`.
pub fn should_allow_rebalance(d: &pb::Domain) -> bool {
    let preferred = preferred_cluster(d);
    let status_registered = d.status == STATUS_REGISTERED || d.status == 0;
    is_managed_by_cadence(d)
        && d.is_global_domain
        && status_registered
        && !preferred.is_empty()
        && preferred != d.active_cluster_name
        && d.clusters.iter().any(|c| c.cluster_name == preferred)
}

pub(crate) fn fail(msg: impl AsRef<str>) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: REASON_GENERIC.to_owned(),
        details: msg.as_ref().as_bytes().to_vec(),
    }
}

const NIL_PARAMS_PANIC: &str = "runtime error: invalid memory address or nil pointer dereference";

pub(super) fn decode_required_activity_params<T: serde::de::DeserializeOwned>(
    raw: &[u8],
) -> Result<T, ActivityFailure> {
    converter::decode::<Option<T>>(raw)
        .map_err(|e| fail(e.to_string()))?
        .ok_or_else(|| {
            let stack = std::backtrace::Backtrace::force_capture().to_string();
            let mut details = converter::encode(NIL_PARAMS_PANIC).unwrap_or_default();
            details.extend(converter::encode(&stack).unwrap_or_default());
            ActivityFailure::Failed {
                reason: REASON_PANIC.to_owned(),
                details,
            }
        })
}

/// Go `getAllDomains`.
pub(crate) async fn get_all_domains(
    fc: &FailoverContext,
    actx: &ActivityContext,
    target: Option<&[String]>,
) -> Result<Vec<pb::Domain>, ActivityFailure> {
    let target = target.filter(|t| !t.is_empty());
    let mut res = Vec::new();
    let mut token = Vec::new();
    loop {
        let resp = fc
            .frontend
            .domain_api()
            .list_domains(tonic::Request::new(pb::ListDomainsRequest {
                page_size: 200,
                next_page_token: token,
            }))
            .await
            .map_err(|e| fail(e.message()))?
            .into_inner();
        token = resp.next_page_token;
        match target {
            Some(t) => res.extend(resp.domains.into_iter().filter(|d| t.contains(&d.name))),
            None => res.extend(resp.domains),
        }
        let _ = actx
            .record_heartbeat(converter::encode(&res.len()).ok())
            .await;
        if token.is_empty() {
            return Ok(res);
        }
    }
}

fn encode_output<T: Serialize>(v: &T) -> ActivityOutput {
    converter::encode(v)
        .map(Some)
        .map_err(|e| fail(e.to_string()))
}

/// Go `GetDomainsActivity`.
pub async fn get_domains_activity(
    fc: FailoverContext,
    actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: Option<GetDomainsActivityParams> =
        converter::decode(&raw).map_err(|e| fail(e.to_string()))?;
    let Some(params) = params else {
        return Err(fail(ERR_MSG_PARAMS_IS_NIL));
    };
    validate_target_and_source_cluster(&params.target_cluster, &params.source_cluster)
        .map_err(fail)?;
    let domains = get_all_domains(&fc, &actx, params.domains.as_deref()).await?;
    let filter = params.cluster_attributes.unwrap_or_default();
    let mut res: Option<Vec<String>> = None;
    for d in domains {
        if should_failover(&d, &params.source_cluster, &filter) {
            res.get_or_insert_with(Vec::new).push(d.name);
        }
    }
    encode_output(&res)
}

/// Go `buildActiveClusters`.
pub fn build_active_clusters(target: &str, attrs: &[ClusterAttribute]) -> pb::ActiveClusters {
    let mut result = pb::ActiveClusters::default();
    for attr in attrs {
        result
            .active_clusters_by_cluster_attribute
            .entry(attr.scope.clone())
            .or_default()
            .cluster_attributes
            .insert(
                attr.name.clone(),
                pb::ActiveClusterInfo {
                    active_cluster_name: target.to_owned(),
                    failover_version: 0,
                },
            );
    }
    result
}

/// Go `FailoverActivity`.
pub async fn failover_activity(
    fc: FailoverContext,
    _actx: ActivityContext,
    raw: Vec<u8>,
) -> ActivityOutput {
    let params: FailoverActivityParams =
        decode_required_activity_params(&raw)?;
    let attrs = params.cluster_attributes.clone().unwrap_or_default();
    let is_active_active = !attrs.is_empty();
    let mut result = FailoverActivityResult::default();
    for domain in params.domains.clone().unwrap_or_default() {
        if let Err(e) = validate_task_list_poller_info(&fc, &params.target_cluster, &domain).await {
            eprintln!("Failed to validate task list poller info: {e}");
            result
                .failed_domains
                .get_or_insert_with(Vec::new)
                .push(domain);
            continue;
        }
        let mut paths = vec!["active_cluster_name".to_owned()];
        let mut req = pb::UpdateDomainRequest {
            name: domain.clone(),
            active_cluster_name: params.target_cluster.clone(),
            ..Default::default()
        };
        if is_active_active {
            req.active_clusters = Some(build_active_clusters(&params.target_cluster, &attrs));
            paths.push("active_clusters".into());
        }
        if let Some(t) = params.graceful_failover_timeout_in_seconds {
            req.failover_timeout = Some(prost_types::Duration {
                seconds: i64::from(t),
                nanos: 0,
            });
            paths.push("failover_timeout".into());
        }
        req.update_mask = Some(prost_types::FieldMask { paths });
        match fc
            .frontend
            .domain_api()
            .update_domain(tonic::Request::new(req))
            .await
        {
            Err(_) => result
                .failed_domains
                .get_or_insert_with(Vec::new)
                .push(domain),
            Ok(_) => result
                .success_domains
                .get_or_insert_with(Vec::new)
                .push(domain),
        }
    }
    encode_output(&result)
}

/// Go `validateTaskListPollerInfo`.
pub(crate) async fn validate_task_list_poller_info(
    fc: &FailoverContext,
    target: &str,
    domain: &str,
) -> Result<(), String> {
    let remote = fc.remote_client(target)?;
    let req = || {
        tonic::Request::new(pb::GetTaskListsByDomainRequest {
            domain: domain.to_owned(),
        })
    };
    let local = fc
        .frontend
        .workflow_api()
        .get_task_lists_by_domain(req())
        .await
        .map_err(|_| format!("failed to get task list for domain {domain}"))?
        .into_inner();
    let remote = remote
        .workflow_api()
        .get_task_lists_by_domain(req())
        .await
        .map_err(|_| format!("failed to get task list for domain {domain}"))?
        .into_inner();
    for (name, tl) in &local.decision_task_list_map {
        if !tl.pollers.is_empty() {
            let ok = remote
                .decision_task_list_map
                .get(name)
                .is_some_and(|r| !r.pollers.is_empty());
            if !ok {
                return Err(format!(
                    "received zero poller in decision task list {name} with domain {domain}"
                ));
            }
        }
    }
    for (name, tl) in &local.activity_task_list_map {
        if !tl.pollers.is_empty() {
            let ok = remote
                .activity_task_list_map
                .get(name)
                .is_some_and(|r| !r.pollers.is_empty());
            if !ok {
                return Err(format!(
                    "received zero poller in decision task list {name} with domain {domain}"
                ));
            }
        }
    }
    Ok(())
}

/// Go `GetDomainsForRebalanceActivity`.
pub async fn get_domains_for_rebalance_activity(
    fc: FailoverContext,
    actx: ActivityContext,
    _raw: Vec<u8>,
) -> ActivityOutput {
    let domains = get_all_domains(&fc, &actx, None).await?;
    let mut res: Option<Vec<DomainRebalanceData>> = None;
    for d in domains {
        if should_allow_rebalance(&d) {
            let preferred_cluster = preferred_cluster(&d);
            res.get_or_insert_with(Vec::new).push(DomainRebalanceData {
                domain_name: d.name,
                preferred_cluster,
            });
        }
    }
    encode_output(&res)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn domain(active: &str, managed: bool, global: bool) -> pb::Domain {
        let mut d = pb::Domain {
            name: "d".into(),
            active_cluster_name: active.into(),
            is_global_domain: global,
            ..Default::default()
        };
        if managed {
            d.data.insert("IsManagedByCadence".into(), " TRUE ".into());
        }
        d
    }

    #[test]
    fn json_decodes_go_field_order_and_null_assignments() {
        let params: FailoverParams = converter::decode(
            br#"{
                "TargetCluster":"first",
                "targetcluster":"second",
                "TARGETCLUSTER":null,
                "BatchFailoverSize":4,
                "batchfailoversize":null,
                "Domains":["discarded"],
                "domains":null,
                "GracefulFailoverTimeoutInSeconds":10,
                "gracefulfailovertimeoutinseconds":null,
                "ClusterAttributes":[null,{"SCOPE":"region","Name":"us"}],
                "ClusterAttributeRebalanceMap":{"region":{"US":"west"}},
                "clusterattributerebalancemap":{"datacenter":{"A":"east"}}
            }"#,
        )
        .unwrap();
        assert_eq!(params.target_cluster, "second");
        assert_eq!(params.batch_failover_size, 4);
        assert_eq!(params.domains, None);
        assert_eq!(params.graceful_failover_timeout_in_seconds, None);
        let attrs = params.cluster_attributes.unwrap();
        assert_eq!(attrs[0], ClusterAttribute::default());
        assert_eq!(attrs[1].scope, "region");
        assert_eq!(attrs[1].name, "us");
        let attributes = params.cluster_attribute_rebalance_map.unwrap();
        assert_eq!(attributes["region"]["US"], "west");
        assert_eq!(attributes["datacenter"]["A"], "east");
    }

    #[test]
    fn null_activity_arguments_with_unguarded_pointers_report_go_panic() {
        let Err(ActivityFailure::Failed { reason, details }) =
            decode_required_activity_params::<FailoverActivityParams>(b"null")
        else {
            panic!("expected a nil-pointer activity failure");
        };
        assert_eq!(reason, REASON_PANIC);
        let details = converter::decode_args(&details).unwrap();
        assert_eq!(details[0], NIL_PARAMS_PANIC);
        assert!(details[1].as_str().is_some());
    }

    #[test]
    fn validate_params_defaults_and_errors() {
        assert_eq!(validate_params(None), Err(ERR_MSG_PARAMS_IS_NIL));
        let mut p = FailoverParams {
            target_cluster: "a".into(),
            source_cluster: "b".into(),
            ..Default::default()
        };
        assert_eq!(validate_params(Some(&mut p)), Ok(()));
        assert_eq!(p.batch_failover_size, 20);
        assert_eq!(p.batch_failover_wait_time_in_seconds, 30);
        p.source_cluster = "a".into();
        assert_eq!(
            validate_params(Some(&mut p)),
            Err(ERR_MSG_TARGET_CLUSTER_IS_SAME_AS_SOURCE)
        );
        p.target_cluster.clear();
        assert_eq!(
            validate_params(Some(&mut p)),
            Err(ERR_MSG_TARGET_CLUSTER_IS_EMPTY)
        );
    }

    #[test]
    fn should_failover_matches_go() {
        assert!(should_failover(&domain("src", true, true), "src", &[]));
        assert!(!should_failover(&domain("src", false, true), "src", &[]));
        assert!(!should_failover(&domain("src", true, false), "src", &[]));
        let mut d = domain("src", true, true);
        d.status = STATUS_DEPRECATED;
        assert!(!should_failover(&d, "src", &[]));
        let mut d = domain("other", true, true);
        d.active_clusters = Some(build_active_clusters(
            "src",
            &[ClusterAttribute {
                scope: "region".into(),
                name: "west".into(),
            }],
        ));
        assert!(should_failover(
            &d,
            "src",
            &[ClusterAttribute {
                scope: "region".into(),
                name: "west".into()
            }]
        ));
        assert!(!should_failover(
            &d,
            "src",
            &[ClusterAttribute {
                scope: "region".into(),
                name: "east".into()
            }]
        ));
    }

    #[test]
    fn should_allow_rebalance_matches_go() {
        let mut d = domain("a", true, true);
        d.data.insert("PreferredCluster".into(), "b".into());
        assert!(!should_allow_rebalance(&d));
        d.clusters.push(pb::ClusterReplicationConfiguration {
            cluster_name: "b".into(),
        });
        assert!(should_allow_rebalance(&d));
        d.active_cluster_name = "b".into();
        assert!(!should_allow_rebalance(&d));
    }

    #[test]
    fn operator_from_memo() {
        let mut memo = BTreeMap::new();
        assert_eq!(get_operator(&memo), "unknown");
        memo.insert("operator".into(), b"\"alice\"".to_vec());
        assert_eq!(get_operator(&memo), "alice");
        memo.insert("operator".into(), b"bad".to_vec());
        assert_eq!(get_operator(&memo), "unknown");
        memo.insert("operator".into(), b"null".to_vec());
        assert_eq!(get_operator(&memo), "");
    }

    #[test]
    fn domains_by_cluster_groups() {
        let m = get_domains_by_cluster(&[
            DomainRebalanceData {
                domain_name: "d1".into(),
                preferred_cluster: "c1".into(),
            },
            DomainRebalanceData {
                domain_name: "d2".into(),
                preferred_cluster: "c1".into(),
            },
        ]);
        assert_eq!(m["c1"], vec!["d1".to_owned(), "d2".to_owned()]);
    }

    #[test]
    fn params_json_uses_go_field_names() {
        let p: FailoverParams = serde_json::from_str(
            r#"{"TargetCluster":"a","SourceCluster":"b","BatchFailoverSize":0,"BatchFailoverWaitTimeInSeconds":0,"Domains":null,"DrillWaitTime":0,"GracefulFailoverTimeoutInSeconds":null}"#,
        )
        .unwrap();
        assert_eq!(p.target_cluster, "a");
        let r = FailoverResult {
            success_domains: Some(vec!["x".into()]),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            r#"{"SuccessDomains":["x"],"FailedDomains":null,"SuccessResetDomains":null,"FailedResetDomains":null}"#
        );
    }
}
