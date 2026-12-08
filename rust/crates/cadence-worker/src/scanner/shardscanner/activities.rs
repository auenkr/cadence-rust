//! Go `shardscanner/activities.go`: the six shardscanner activities. The Go
//! activity contexts are keyed by workflow type name (`contextKey`); here the
//! same lookup uses `ActivityInfo::workflow_type` over a shared map.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cadence_persistence::history_contract::GoExecutionStore;
use cadence_persistence::history_reader::HistoryNodeStore;
use cadence_proto::api as pb;
use serde::{Deserialize, Serialize};

use crate::client::CadenceClient;
use crate::dynconfig::WorkerDynamicConfig;
use crate::metrics::{inc_counter, record_timer_and_histogram_tagged, update_gauge_tagged, Sink};
use crate::reconciliation::blobstore::Client as BlobClient;
use crate::reconciliation::domain_cache::{DomainCache, NegativeDomainCache};
use crate::reconciliation::entity::{ConcreteExecution, CurrentExecution, Timer};
use crate::reconciliation::fetcher::{
    concrete_execution_page, current_execution_page, user_timer_page, Retryer,
};
use crate::reconciliation::store::{BlobstoreIterator, Keys};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput, ActivityRegistry};
use crate::sdk::converter;
use crate::sdk::core::REASON_GENERIC;
use crate::workercommon::SYSTEM_DOMAIN;

use super::hooks::ScanType;
use super::iterator::{FetchFn, PageIterator};
use super::shard::{tag_value, AllowDomain, Scope, ShardFixer, ShardScanner};
use super::types::*;
use crate::scanner as sc;

pub const SHARD_CORRUPT_KEYS_QUERY: &str = "shard_corrupt_keys";

const CADENCE_LATENCY: &str = "cadence_latency";
const CADENCE_LATENCY_HISTOGRAM: &str = "cadence_latency_ns";
const CADENCE_FAILURES: &str = "cadence_errors";
/// Go SDK heartbeat throttle: 0.8 * HeartbeatTimeout (1m).
const HEARTBEAT_THROTTLE: Duration = Duration::from_secs(48);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Scanner,
    Fixer,
}

/// Go `ScannerContext` / `FixerContext` (resource + config + hooks + scope).
pub struct ShardScannerContext {
    pub kind: Kind,
    pub scan_type: ScanType,
    pub dynamic: WorkerDynamicConfig,
    pub sink: Sink,
    /// Go `ExecutionsScannerScope` / `ExecutionsFixerScope` operation.
    pub operation: &'static str,
    pub exec: Arc<dyn GoExecutionStore>,
    pub history: Option<Arc<dyn HistoryNodeStore>>,
    /// Go `resource.GetBlobstoreClient()` (nil when the filestore failed).
    pub blobstore: Option<Arc<dyn BlobClient>>,
    pub domain_cache: Arc<dyn DomainCache>,
    pub client: CadenceClient,
}

/// Contexts by workflow type name.
pub type Contexts = Arc<HashMap<String, Arc<ShardScannerContext>>>;

/// Go `errors.New(msg)` returned from an activity: generic reason, raw bytes.
pub fn go_err(msg: impl Into<String>) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: REASON_GENERIC.to_owned(),
        details: msg.into().into_bytes(),
    }
}

/// Go `cadence.NewCustomError(reason)`.
pub fn custom_err(reason: &str) -> ActivityFailure {
    ActivityFailure::Failed {
        reason: reason.to_owned(),
        details: Vec::new(),
    }
}

fn get_context(
    contexts: &Contexts,
    ctx: &ActivityContext,
    kind: Kind,
) -> Result<Arc<ShardScannerContext>, ActivityFailure> {
    let name = &ctx.info.workflow_type;
    match contexts.get(name) {
        Some(c) if c.kind == kind => Ok(c.clone()),
        _ => {
            let t = match kind {
                Kind::Scanner => "shardscanner.ScannerContext",
                Kind::Fixer => "shardscanner.FixerContext",
            };
            Err(go_err(format!(
                "context type is not {t} for a key {name:?}"
            )))
        }
    }
}

fn decode_input<T: serde::de::DeserializeOwned>(input: &[u8]) -> Result<T, ActivityFailure> {
    converter::decode(input).map_err(|e| go_err(e.to_string()))
}

fn encode_output<T: Serialize>(v: &T) -> ActivityOutput {
    converter::encode(v)
        .map(Some)
        .map_err(|e| go_err(e.to_string()))
}

fn scope(c: &ShardScannerContext, activity: &str, workflow_type: &str) -> Scope {
    Scope {
        sink: c.sink.clone(),
        operation: c.operation.to_owned(),
        tags: vec![
            ("activityType".into(), tag_value(activity).into()),
            ("workflowType".into(), tag_value(workflow_type).into()),
            ("domain".into(), SYSTEM_DOMAIN.into()),
        ],
    }
}

fn scope_tags(s: &Scope) -> Vec<(&str, &str)> {
    s.tags
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// Go `activity.RecordHeartbeat(ctx, details)` with the SDK's throttling.
fn heartbeater(ctx: &ActivityContext, details: Vec<u8>) -> impl FnMut() + Send {
    let ctx = ctx.clone();
    let last: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    move || {
        let mut l = last.lock().unwrap();
        if l.is_some_and(|t| t.elapsed() < HEARTBEAT_THROTTLE) {
            return;
        }
        *l = Some(Instant::now());
        let (ctx, details) = (ctx.clone(), details.clone());
        tokio::spawn(async move {
            let _ = ctx.record_heartbeat(Some(details)).await;
        });
    }
}

/// Go `scannerConfigActivity`.
pub async fn scanner_config_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let params: ScannerConfigActivityParams = decode_input(&input)?;
    let c = get_context(&contexts, &ctx, Kind::Scanner)?;
    let hook = Some(c.scan_type.scanner_custom_config(&c.dynamic));
    let result = super::super::executions::resolve_scanner_config(
        c.scan_type.generic_config(&c.dynamic),
        hook,
        params.overwrites,
    );
    encode_output(&result)
}

/// Go `scanShardActivity`.
pub async fn scan_shard_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let params: ScanShardActivityParams = decode_input(&input)?;
    let mut hb = ScanShardHeartbeatDetails {
        last_shard_index_handled: -1,
        reports: None,
    };
    let c = get_context(&contexts, &ctx, Kind::Scanner)?;
    if let Some(d) = ctx
        .info
        .heartbeat_details
        .as_deref()
        .filter(|d| !d.is_empty())
    {
        hb = decode_input::<Option<_>>(d)?.unwrap_or(hb);
    }
    let shards = params.shards.clone().unwrap_or_default();
    let mut i = hb.last_shard_index_handled + 1;
    while i < shards.len() as i64 {
        let report = scan_shard(&c, &ctx, &params, shards[i as usize], &hb).await?;
        let mut reports = hb.reports.take().unwrap_or_default();
        reports.push(report);
        hb = ScanShardHeartbeatDetails {
            last_shard_index_handled: i,
            reports: Some(reports),
        };
        i += 1;
    }
    encode_output(&hb.reports)
}

fn fetch<E, F, Fut>(pr: Retryer, f: F) -> FetchFn<E>
where
    F: Fn(Retryer, Option<Vec<u8>>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<crate::reconciliation::fetcher::Page<E>, String>>
        + Send
        + 'static,
{
    Box::new(move |token| Box::pin(f(pr.clone(), token)))
}

async fn scan_shard(
    c: &ShardScannerContext,
    ctx: &ActivityContext,
    params: &ScanShardActivityParams,
    shard_id: i32,
    hb: &ScanShardHeartbeatDetails,
) -> Result<ScanReport, ActivityFailure> {
    let scope = scope(c, sc::SHARD_SCAN_ACTIVITY, &ctx.info.workflow_type);
    let started = Instant::now();
    let result = scan_shard_inner(c, ctx, params, shard_id, hb, &scope).await;
    record_timer_and_histogram_tagged(
        &*scope.sink,
        &scope.operation,
        CADENCE_LATENCY,
        CADENCE_LATENCY_HISTOGRAM,
        started.elapsed(),
        &scope_tags(&scope),
    );
    result
}

async fn scan_shard_inner(
    c: &ShardScannerContext,
    ctx: &ActivityContext,
    params: &ScanShardActivityParams,
    shard_id: i32,
    hb: &ScanShardHeartbeatDetails,
    scope: &Scope,
) -> Result<ScanReport, ActivityFailure> {
    let pr = Retryer::new(shard_id, c.exec.clone(), c.history.clone()).with_activity(ctx);
    let blob = c
        .blobstore
        .clone()
        .ok_or_else(|| go_err("blobstore client is not configured"))?;
    let flush = params.blobstore_flush_threshold.max(0) as usize;
    let dc: Arc<dyn DomainCache> = Arc::new(NegativeDomainCache::new(c.domain_cache.clone()));
    let manager = c
        .scan_type
        .scanner_manager(&pr, params.scanner_config.as_ref(), &dc);
    let mut progress = heartbeater(
        ctx,
        converter::encode(hb).map_err(|e| go_err(e.to_string()))?,
    );
    let page_size = params.page_size;
    let report = match c.scan_type {
        ScanType::Concrete => {
            let itr = PageIterator::<ConcreteExecution>::new(fetch(pr, move |pr, t| async move {
                concrete_execution_page(&pr, page_size, t).await
            }))
            .await;
            ShardScanner::new(shard_id, itr, blob, flush, manager, scope.clone(), dc)
                .scan(&mut progress)
                .await
        }
        ScanType::Current => {
            let itr = PageIterator::<CurrentExecution>::new(fetch(pr, move |pr, t| async move {
                current_execution_page(&pr, page_size, t).await
            }))
            .await;
            ShardScanner::new(shard_id, itr, blob, flush, manager, scope.clone(), dc)
                .scan(&mut progress)
                .await
        }
        ScanType::Timers => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as i64)
                .unwrap_or_default();
            // Go returns a nil iterator here, which panics in Scan.
            let (min, max) = ScanType::timer_window(params.scanner_config.as_ref(), now)
                .unwrap_or_else(|| {
                    panic!("runtime error: invalid memory address or nil pointer dereference")
                });
            let itr = PageIterator::<Timer>::new(fetch(pr, move |pr, t| async move {
                user_timer_page(&pr, min, max, page_size, t).await
            }))
            .await;
            ShardScanner::new(shard_id, itr, blob, flush, manager, scope.clone(), dc)
                .scan(&mut progress)
                .await
        }
    };
    if report.result.control_flow_failure.is_some() {
        inc_counter(
            &*scope.sink,
            &scope.operation,
            CADENCE_FAILURES,
            &scope_tags(scope),
        );
    }
    Ok(report)
}

async fn fixer_rpc<T>(
    ctx: &ActivityContext,
    rpc: impl std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, ActivityFailure> {
    tokio::select! {
        biased;
        error = ctx.done() => Err(go_err(error)),
        result = rpc => result
            .map(tonic::Response::into_inner)
            .map_err(|status| go_err(status.message())),
    }
}

fn fixer_request<T>(ctx: &ActivityContext, body: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    if let Some(remaining) = ctx.remaining_time() {
        request.set_timeout(remaining);
    }
    request
}

/// Go `fixerCorruptedKeysActivity`.
pub async fn fixer_corrupted_keys_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let mut params: FixerCorruptedKeysActivityParams = decode_input(&input)?;
    let c = get_context(&contexts, &ctx, Kind::Fixer)?;
    if params.scanner_workflow_run_id.is_empty() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let req = pb::ListClosedWorkflowExecutionsRequest {
            domain: SYSTEM_DOMAIN.into(),
            page_size: 10,
            next_page_token: Vec::new(),
            start_time_filter: Some(pb::StartTimeFilter {
                earliest_time: Some(prost_types::Timestamp {
                    seconds: 0,
                    nanos: 0,
                }),
                latest_time: Some(prost_types::Timestamp {
                    seconds: now.as_secs() as i64,
                    nanos: now.subsec_nanos() as i32,
                }),
            }),
            filters: Some(
                pb::list_closed_workflow_executions_request::Filters::ExecutionFilter(
                    pb::WorkflowExecutionFilter {
                        workflow_id: params.scanner_workflow_workflow_id.clone(),
                        run_id: String::new(),
                    },
                ),
            ),
        };
        let resp = fixer_rpc(
            &ctx,
            c.client
                .visibility_api()
                .list_closed_workflow_executions(fixer_request(&ctx, req)),
        )
        .await?;
        if resp.executions.len() > 10 {
            return Err(go_err("got unexpected number of executions back from list"));
        }
        for e in &resp.executions {
            if e.close_status == pb::WorkflowExecutionCloseStatus::ContinuedAsNew as i32 {
                params.scanner_workflow_run_id =
                    e.workflow_execution.clone().unwrap_or_default().run_id;
                break;
            }
        }
        if params.scanner_workflow_run_id.is_empty() {
            return Err(go_err(
                "failed to find a recent scanner workflow execution with ContinuedAsNew status",
            ));
        }
    }
    let execution = pb::WorkflowExecution {
        workflow_id: params.scanner_workflow_workflow_id.clone(),
        run_id: params.scanner_workflow_run_id.clone(),
    };
    let request = pb::DescribeWorkflowExecutionRequest {
        domain: SYSTEM_DOMAIN.into(),
        workflow_execution: Some(execution.clone()),
        ..Default::default()
    };
    let desc = fixer_rpc(
        &ctx,
        c.client
            .workflow_api()
            .describe_workflow_execution(fixer_request(&ctx, request)),
    )
    .await?;
    let close_status = desc
        .workflow_execution_info
        .map(|i| i.close_status)
        .unwrap_or_default();
    if close_status == pb::WorkflowExecutionCloseStatus::Invalid as i32 {
        return Err(custom_err(ERR_SCAN_WORKFLOW_NOT_CLOSED));
    }
    let query_args = PaginatedShardQueryRequest {
        starting_shard_id: params.starting_shard_id,
        limit_shards: None,
    };
    let query_args = serde_json::to_vec(&query_args).map_err(|_| custom_err(ERR_SERIALIZATION))?;
    let request = pb::QueryWorkflowRequest {
        domain: SYSTEM_DOMAIN.into(),
        workflow_execution: Some(execution),
        query: Some(pb::WorkflowQuery {
            query_type: SHARD_CORRUPT_KEYS_QUERY.into(),
            query_args: Some(pb::Payload { data: query_args }),
        }),
        ..Default::default()
    };
    let resp = fixer_rpc(
        &ctx,
        c.client
            .workflow_api()
            .query_workflow(fixer_request(&ctx, request)),
    )
    .await?;
    let data = resp.query_result.map(|p| p.data).unwrap_or_default();
    let result: ShardCorruptKeysQueryResult =
        serde_json::from_slice(&data).map_err(|_| custom_err(ERR_SERIALIZATION))?;
    let mut corrupted = Vec::new();
    let (mut min, mut max): (Option<i32>, Option<i32>) = (None, None);
    for (sid, keys) in result.result {
        if min.is_none_or(|m| m > sid) {
            min = Some(sid);
        }
        if max.is_none_or(|m| m < sid) {
            max = Some(sid);
        }
        corrupted.push(CorruptedKeysEntry {
            shard_id: sid,
            corrupted_keys: keys,
        });
    }
    encode_output(&FixerCorruptedKeysActivityResult {
        corrupted_keys: (!corrupted.is_empty()).then_some(corrupted),
        min_shard: min,
        max_shard: max,
        shard_query_pagination_token: result.shard_query_pagination_token,
    })
}

/// Go `FixShardConfigParams`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FixShardConfigParams {}

/// Go `FixShardConfigResults`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase", default)]
pub struct FixShardConfigResults {
    pub enabled_invariants: Option<CustomScannerConfig>,
}

/// Go `fixerConfigActivity`.
pub async fn fixer_config_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let _: Option<FixShardConfigParams> = decode_input(&input).ok();
    let c = get_context(&contexts, &ctx, Kind::Fixer)?;
    let cfg = c
        .scan_type
        .fixer_custom_config(&c.dynamic)
        .unwrap_or_default();
    if cfg.is_empty() {
        return Err(go_err(
            r#"invalid empty fixer config, you must explicitly specify "true" or "false" for all relevant invariants"#,
        ));
    }
    encode_output(&FixShardConfigResults {
        enabled_invariants: Some(cfg),
    })
}

/// Go `fixShardActivity`.
pub async fn fix_shard_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let params: FixShardActivityParams = decode_input(&input)?;
    let c = get_context(&contexts, &ctx, Kind::Fixer)?;
    let mut hb = FixShardHeartbeatDetails {
        last_shard_index_handled: -1,
        reports: None,
    };
    if let Some(d) = ctx
        .info
        .heartbeat_details
        .as_deref()
        .filter(|d| !d.is_empty())
    {
        hb = decode_input::<Option<_>>(d)?.unwrap_or(hb);
    }
    let entries = params.corrupted_keys_entries.clone().unwrap_or_default();
    let mut i = hb.last_shard_index_handled + 1;
    while i < entries.len() as i64 {
        let e = &entries[i as usize];
        let report =
            fix_shard(&c, &ctx, &params, e.shard_id, e.corrupted_keys.clone(), &hb).await?;
        let mut reports = hb.reports.take().unwrap_or_default();
        reports.push(report);
        hb = FixShardHeartbeatDetails {
            last_shard_index_handled: i,
            reports: Some(reports),
        };
        i += 1;
    }
    encode_output(&hb.reports)
}

async fn fix_shard(
    c: &Arc<ShardScannerContext>,
    ctx: &ActivityContext,
    params: &FixShardActivityParams,
    shard_id: i32,
    keys: Keys,
    hb: &FixShardHeartbeatDetails,
) -> Result<FixReport, ActivityFailure> {
    let scope = scope(c, sc::SHARD_FIX_ACTIVITY, &ctx.info.workflow_type);
    let started = Instant::now();
    let result = fix_shard_inner(c, ctx, params, shard_id, keys, hb, &scope).await;
    record_timer_and_histogram_tagged(
        &*scope.sink,
        &scope.operation,
        CADENCE_LATENCY,
        CADENCE_LATENCY_HISTOGRAM,
        started.elapsed(),
        &scope_tags(&scope),
    );
    result
}

async fn fix_shard_inner(
    c: &Arc<ShardScannerContext>,
    ctx: &ActivityContext,
    params: &FixShardActivityParams,
    shard_id: i32,
    keys: Keys,
    hb: &FixShardHeartbeatDetails,
    scope: &Scope,
) -> Result<FixReport, ActivityFailure> {
    let pr = Retryer::new(shard_id, c.exec.clone(), c.history.clone()).with_activity(ctx);
    let blob = c
        .blobstore
        .clone()
        .ok_or_else(|| go_err("blobstore client is not configured"))?;
    let flush = params
        .resolved_fixer_workflow_config
        .blobstore_flush_threshold
        .max(0) as usize;
    let dc: Arc<dyn DomainCache> = Arc::new(NegativeDomainCache::new(c.domain_cache.clone()));
    let manager = c.scan_type.fixer_manager(&pr, params, &dc);
    let mut progress = heartbeater(
        ctx,
        converter::encode(hb).map_err(|e| go_err(e.to_string()))?,
    );
    let allow: AllowDomain = {
        let (c, t) = (c.clone(), c.scan_type);
        Arc::new(move |domain: &str| t.allow_domain(&c.dynamic, domain))
    };
    let report = match c.scan_type {
        ScanType::Concrete => {
            let itr = BlobstoreIterator::<ConcreteExecution>::new(blob.clone(), keys);
            ShardFixer::new(
                shard_id,
                manager,
                itr,
                blob,
                flush,
                dc,
                allow,
                scope.clone(),
            )
            .fix(&mut progress)
            .await
        }
        ScanType::Current => {
            let itr = BlobstoreIterator::<CurrentExecution>::new(blob.clone(), keys);
            ShardFixer::new(
                shard_id,
                manager,
                itr,
                blob,
                flush,
                dc,
                allow,
                scope.clone(),
            )
            .fix(&mut progress)
            .await
        }
        ScanType::Timers => {
            let itr = BlobstoreIterator::<Timer>::new(blob.clone(), keys);
            ShardFixer::new(
                shard_id,
                manager,
                itr,
                blob,
                flush,
                dc,
                allow,
                scope.clone(),
            )
            .fix(&mut progress)
            .await
        }
    };
    if report.result.control_flow_failure.is_some() {
        inc_counter(
            &*scope.sink,
            &scope.operation,
            CADENCE_FAILURES,
            &scope_tags(scope),
        );
    }
    Ok(report)
}

/// Go `scannerEmitMetricsActivity`.
pub async fn scanner_emit_metrics_activity(
    contexts: Contexts,
    ctx: ActivityContext,
    input: Vec<u8>,
) -> ActivityOutput {
    let params: ScannerEmitMetricsActivityParams = decode_input(&input)?;
    let c = get_context(&contexts, &ctx, Kind::Scanner)?;
    let scope = scope(
        &c,
        sc::SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
        &ctx.info.workflow_type,
    );
    let tags = scope_tags(&scope);
    let g = |name: &'static str, v: i64| {
        update_gauge_tagged(&*scope.sink, &scope.operation, name, v as f64, &tags)
    };
    g("cadence_shard_success", params.shard_success_count);
    g(
        "cadence_shard_failure",
        params.shard_control_flow_failure_count,
    );
    let agg = &params.aggregate_report_result;
    g("scanner_executions", agg.entities_count);
    g("scanner_corrupted", agg.corrupted_count);
    g("scanner_check_failed", agg.check_failed_count);
    for (k, v) in agg.corruption_by_type.iter().flatten() {
        let mut t = tags.clone();
        t.push(("invariantType", tag_value(k)));
        update_gauge_tagged(
            &*scope.sink,
            &scope.operation,
            "scanner_corruption_by_type",
            *v as f64,
            &t,
        );
    }
    if params.shard_success_count == 0 {
        return Ok(None);
    }
    let s = &params.shard_distribution_stats;
    g("scanner_shard_size_max", s.max);
    g("scanner_shard_size_median", s.median);
    g("scanner_shard_size_min", s.min);
    g("scanner_shard_size_ninety", s.p90);
    g("scanner_shard_size_seventy_five", s.p75);
    g("scanner_shard_size_twenty_five", s.p25);
    g("scanner_shard_size_ten", s.p10);
    Ok(None)
}

/// Go `RegisterActivity` of all six shardscanner activities.
pub fn register(reg: &mut ActivityRegistry, contexts: Contexts) {
    macro_rules! reg {
        ($name:expr, $f:path) => {{
            let c = contexts.clone();
            reg.register($name, move |ctx, input| $f(c.clone(), ctx, input));
        }};
    }
    reg!(
        sc::SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
        scanner_emit_metrics_activity
    );
    reg!(sc::SHARD_SCANNER_CONFIG_ACTIVITY, scanner_config_activity);
    reg!(sc::SHARD_FIXER_CONFIG_ACTIVITY, fixer_config_activity);
    reg!(sc::SHARD_SCAN_ACTIVITY, scan_shard_activity);
    reg!(
        sc::SHARD_CORRUPTED_KEYS_ACTIVITY,
        fixer_corrupted_keys_activity
    );
    reg!(sc::SHARD_FIX_ACTIVITY, fix_shard_activity);
}
