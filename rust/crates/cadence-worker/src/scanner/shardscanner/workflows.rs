//! Go `shardscanner/scanner_workflow.go`, `fixer_workflow.go` and the workflow
//! helpers of `types.go` (`getBatchIndices`, activity options,
//! `GetCorruptedKeys`), plus the six per-type workflow entry points of
//! `executions/` and `timers/`.
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::scanner as sc;
use crate::sdk::converter;
use crate::sdk::core::{
    ActivityOptions, RetryPolicy, WorkflowContext, WorkflowError, WorkflowResult, DEFAULT_VERSION,
    REASON_GENERIC,
};
use crate::sdk::registry::Registry;

use super::activities::{FixShardConfigParams, FixShardConfigResults, SHARD_CORRUPT_KEYS_QUERY};
use super::aggregators::{ShardFixResultAggregator, ShardScanResultAggregator};
use super::coroutine::go_error_string;
use super::types::*;

pub const SHARD_REPORT_QUERY: &str = "shard_report";
pub const SHARD_STATUS_QUERY: &str = "shard_status";
pub const SHARD_STATUS_SUMMARY_QUERY: &str = "shard_status_summary";
pub const AGGREGATE_REPORT_QUERY: &str = "aggregate_report";
pub const SHARD_SIZE_QUERY: &str = "shard_size";
pub const ALL_RESULTS_QUERY: &str = "all_results";
const SCAN_SHARD_REPORT_CHAN: &str = "scanShardReportChan";
const FIX_SHARD_REPORT_CHAN: &str = "fixShardReportChan";

/// Go `errors.New(msg)` returned from a workflow: generic reason, raw bytes.
fn go_err(msg: impl Into<String>) -> WorkflowError {
    WorkflowError::Failed {
        reason: REASON_GENERIC.to_owned(),
        details: msg.into().into_bytes(),
    }
}

fn non_retriable() -> Vec<String> {
    vec![
        ERR_SCAN_WORKFLOW_NOT_CLOSED.into(),
        ERR_SERIALIZATION.into(),
        ERR_MISSING_HOOKS.into(),
    ]
}

/// Go `getShortActivityContext`.
pub fn short_activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(60),
        start_to_close: Duration::from_secs(5 * 60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(1),
            backoff_coefficient: 1.7,
            expiration_interval: Duration::from_secs(10 * 60),
            non_retriable_error_reasons: non_retriable(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go `getLongActivityContext`.
pub fn long_activity_options() -> ActivityOptions {
    ActivityOptions {
        schedule_to_start: Duration::from_secs(60),
        start_to_close: Duration::from_secs(48 * 3600),
        heartbeat: Duration::from_secs(60),
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::from_secs(1),
            backoff_coefficient: 1.7,
            expiration_interval: Duration::from_secs(48 * 3600),
            non_retriable_error_reasons: non_retriable(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go `getBatchIndices` (a batch size of 0 never cuts, giving one batch).
pub fn get_batch_indices(
    batch_size: i32,
    concurrency: i32,
    slice_length: usize,
    worker_idx: i32,
) -> Vec<Vec<usize>> {
    let mut batches = Vec::new();
    let mut curr = Vec::new();
    for i in 0..slice_length {
        if (i as i64) % (concurrency as i64) == worker_idx as i64 {
            curr.push(i);
            if curr.len() as i64 == batch_size as i64 {
                batches.push(std::mem::take(&mut curr));
            }
        }
    }
    if !curr.is_empty() {
        batches.push(curr);
    }
    batches
}

fn batches_of<T: Clone>(batch_size: i32, concurrency: i32, items: &[T], idx: i32) -> Vec<Vec<T>> {
    get_batch_indices(batch_size, concurrency, items.len(), idx)
        .into_iter()
        .map(|b| b.into_iter().map(|i| items[i].clone()).collect())
        .collect()
}

fn decode<T: DeserializeOwned>(input: &[u8]) -> Result<T, String> {
    converter::decode(input).map_err(|e| e.to_string())
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, String> {
    converter::encode(v).map_err(|e| e.to_string())
}

fn set_handler<A, R, F>(ctx: &WorkflowContext, name: &str, f: F)
where
    A: DeserializeOwned,
    R: Serialize,
    F: Fn(A) -> Result<R, String> + 'static,
{
    ctx.set_query_handler(name, move |args| encode(&f(decode(args)?)?));
}

fn set_handler0<R, F>(ctx: &WorkflowContext, name: &str, f: F)
where
    R: Serialize,
    F: Fn() -> Result<R, String> + 'static,
{
    ctx.set_query_handler(name, move |_| encode(&f()?));
}

/// Go `getScanHandlers`.
fn set_scan_handlers(ctx: &WorkflowContext, agg: &Rc<RefCell<ShardScanResultAggregator>>) {
    let a = agg.clone();
    set_handler(ctx, SHARD_REPORT_QUERY, move |id: i32| {
        a.borrow().get_report(id)
    });
    let a = agg.clone();
    set_handler(
        ctx,
        SHARD_STATUS_QUERY,
        move |r: PaginatedShardQueryRequest| a.borrow().get_status_result(r),
    );
    let a = agg.clone();
    set_handler0(ctx, SHARD_STATUS_SUMMARY_QUERY, move || {
        Ok(a.borrow().get_status_summary())
    });
    let a = agg.clone();
    set_handler0(ctx, AGGREGATE_REPORT_QUERY, move || {
        Ok(a.borrow().get_aggregate_report())
    });
    let a = agg.clone();
    set_handler(
        ctx,
        SHARD_CORRUPT_KEYS_QUERY,
        move |r: PaginatedShardQueryRequest| a.borrow().get_corruption_keys(r),
    );
    let a = agg.clone();
    set_handler(ctx, SHARD_SIZE_QUERY, move |r: ShardSizeQueryRequest| {
        a.borrow().get_shard_size_query_result(r)
    });
    let a = agg.clone();
    set_handler0(ctx, ALL_RESULTS_QUERY, move || {
        a.borrow().get_all_scan_results()
    });
}

/// Go `setHandlers` (fixer). The aggregator is always set before the
/// handlers are registered, so Go's `errQueryNotReady` branch is unreachable.
fn set_fix_handlers(ctx: &WorkflowContext, agg: &Rc<RefCell<ShardFixResultAggregator>>) {
    let a = agg.clone();
    set_handler(ctx, SHARD_REPORT_QUERY, move |id: i32| {
        a.borrow().get_report(id)
    });
    let a = agg.clone();
    set_handler(
        ctx,
        SHARD_STATUS_QUERY,
        move |r: PaginatedShardQueryRequest| a.borrow().get_status_result(r),
    );
    let a = agg.clone();
    set_handler0(ctx, SHARD_STATUS_SUMMARY_QUERY, move || {
        Ok(a.borrow().get_status_summary())
    });
    let a = agg.clone();
    set_handler0(ctx, AGGREGATE_REPORT_QUERY, move || {
        Ok(a.borrow().get_aggregation())
    });
    let a = agg.clone();
    set_handler0(ctx, ALL_RESULTS_QUERY, move || {
        a.borrow().get_all_fix_results()
    });
}

/// Go `NewScannerWorkflow` + `ScannerWorkflow.Start`.
pub async fn scanner_workflow(
    ctx: WorkflowContext,
    name: &str,
    params: ScannerWorkflowParams,
) -> WorkflowResult {
    if name.is_empty() {
        return Err(go_err("workflow name is not provided"));
    }
    params
        .shards
        .validate()
        .map_err(|e| go_err(e.go_message()))?;
    let (shards, min, max) = params
        .shards
        .flatten()
        .map_err(|e| go_err(e.go_message()))?;
    let agg = Rc::new(RefCell::new(ShardScanResultAggregator::new(
        &shards, min, max,
    )));
    set_scan_handlers(&ctx, &agg);

    let resolved: ResolvedScannerWorkflowConfig = ctx
        .execute_activity(
            sc::SHARD_SCANNER_CONFIG_ACTIVITY,
            &short_activity_options(),
            &ScannerConfigActivityParams {
                overwrites: params.scanner_workflow_config_overwrites.clone(),
            },
        )
        .get()
        .await?;
    if !resolved.generic.enabled {
        return Ok(None);
    }

    let shards = Rc::new(shards);
    for idx in 0..resolved.generic.concurrency {
        let (ctx2, shards, cfg) = (ctx.clone(), shards.clone(), resolved.clone());
        ctx.go(async move {
            let ctx = ctx2;
            let g = &cfg.generic;
            for batch in batches_of(g.activity_batch_size, g.concurrency, &shards, idx) {
                let r = ctx
                    .execute_activity(
                        sc::SHARD_SCAN_ACTIVITY,
                        &long_activity_options(),
                        &ScanShardActivityParams {
                            shards: Some(batch),
                            page_size: g.page_size,
                            blobstore_flush_threshold: g.blobstore_flush_threshold,
                            scanner_config: cfg.custom.clone(),
                        },
                    )
                    .get::<Option<Vec<ScanReport>>>()
                    .await;
                match r {
                    Err(e) => {
                        let msg = ScanReportError {
                            reports: None,
                            error_str: Some(go_error_string(&e)),
                        };
                        ctx.signal_channel(SCAN_SHARD_REPORT_CHAN).send(&msg);
                        return;
                    }
                    Ok(reports) => {
                        ctx.signal_channel(SCAN_SHARD_REPORT_CHAN)
                            .send(&ScanReportError {
                                reports,
                                error_str: None,
                            });
                    }
                }
            }
        });
    }

    let main = async {
        let mut i = 0;
        while i < shards.len() {
            let report: ScanReportError = ctx
                .signal_channel(SCAN_SHARD_REPORT_CHAN)
                .receive::<ScanReportError>()
                .await
                .expect("decode channel value");
            if let Some(e) = report.error_str {
                return Err(go_err(e));
            }
            for r in report.reports.unwrap_or_default() {
                agg.borrow_mut().add_report(r);
                i += 1;
            }
        }
        Ok(())
    };
    main.await?;

    let (summary, aggregate, stats) = {
        let a = agg.borrow();
        (
            a.get_status_summary(),
            a.get_aggregate_report(),
            a.get_shard_distribution_stats(),
        )
    };
    ctx.execute_activity(
        sc::SHARD_SCANNER_EMIT_METRICS_ACTIVITY,
        &short_activity_options(),
        &ScannerEmitMetricsActivityParams {
            shard_success_count: summary
                .get(SHARD_STATUS_SUCCESS)
                .copied()
                .unwrap_or_default(),
            shard_control_flow_failure_count: summary
                .get(SHARD_STATUS_CONTROL_FLOW_FAILURE)
                .copied()
                .unwrap_or_default(),
            aggregate_report_result: aggregate,
            shard_distribution_stats: stats,
        },
    )
    .await?;
    Ok(None)
}

/// Go `GetCorruptedKeys`.
async fn get_corrupted_keys(
    ctx: &WorkflowContext,
    params: &FixerWorkflowParams,
) -> Result<FixerCorruptedKeysActivityResult, WorkflowError> {
    let mut req = FixerCorruptedKeysActivityParams {
        scanner_workflow_workflow_id: params.scanner_workflow_workflow_id.clone(),
        scanner_workflow_run_id: params.scanner_workflow_run_id.clone(),
        starting_shard_id: None,
    };
    let mut keys = crate::scanner::executions::CorruptedKeysAccumulator::default();
    while keys.should_fetch() {
        req.starting_shard_id = keys.starting_shard_id();
        let res: FixerCorruptedKeysActivityResult = ctx
            .execute_activity(
                sc::SHARD_CORRUPTED_KEYS_ACTIVITY,
                &short_activity_options(),
                &req,
            )
            .get()
            .await?;
        keys.add_page(res);
    }
    Ok(keys.finish())
}

/// Go `NewFixerWorkflow` + `FixerWorkflow.Start`.
pub async fn fixer_workflow(
    ctx: WorkflowContext,
    name: &str,
    params: FixerWorkflowParams,
) -> WorkflowResult {
    if name.is_empty() {
        return Err(go_err("workflow name is not provided"));
    }
    let keys = get_corrupted_keys(&ctx, &params).await?;
    let entries = keys
        .corrupted_keys
        .ok_or_else(|| go_err("corrupted keys not found"))?;
    // Go dereferences MinShard/MaxShard; both are set whenever keys are.
    let (min, max) = (
        keys.min_shard.unwrap_or_default(),
        keys.max_shard.unwrap_or_default(),
    );
    let agg = Rc::new(RefCell::new(ShardFixResultAggregator::new(
        &entries, min, max,
    )));
    set_fix_handlers(&ctx, &agg);

    let resolved = crate::scanner::executions::resolve_fixer_config(
        params.fixer_workflow_config_overwrites.clone(),
    );
    let mut enabled: Option<CustomScannerConfig> = None;
    if ctx.get_version("dynamic fixer config", DEFAULT_VERSION, 1)? == 1 {
        let out: FixShardConfigResults = ctx
            .execute_activity(
                sc::SHARD_FIXER_CONFIG_ACTIVITY,
                &short_activity_options(),
                &FixShardConfigParams {},
            )
            .get()
            .await?;
        enabled = out.enabled_invariants;
    }

    let entries = Rc::new(entries);
    for idx in 0..resolved.concurrency {
        let (ctx2, entries, enabled) = (ctx.clone(), entries.clone(), enabled.clone());
        ctx.go(async move {
            let ctx = ctx2;
            for batch in batches_of(
                resolved.activity_batch_size,
                resolved.concurrency,
                &entries,
                idx,
            ) {
                let r = ctx
                    .execute_activity(
                        sc::SHARD_FIX_ACTIVITY,
                        &long_activity_options(),
                        &FixShardActivityParams {
                            corrupted_keys_entries: Some(batch),
                            resolved_fixer_workflow_config: resolved,
                            enabled_invariants: enabled.clone(),
                        },
                    )
                    .get::<Option<Vec<FixReport>>>()
                    .await;
                match r {
                    Err(e) => {
                        let msg = FixReportError {
                            reports: None,
                            error_str: Some(go_error_string(&e)),
                        };
                        ctx.signal_channel(FIX_SHARD_REPORT_CHAN).send(&msg);
                        return;
                    }
                    Ok(reports) => {
                        ctx.signal_channel(FIX_SHARD_REPORT_CHAN)
                            .send(&FixReportError {
                                reports,
                                error_str: None,
                            });
                    }
                }
            }
        });
    }

    let main = async {
        let mut i = 0;
        while i < entries.len() {
            let report: FixReportError = ctx
                .signal_channel(FIX_SHARD_REPORT_CHAN)
                .receive::<FixReportError>()
                .await
                .expect("decode channel value");
            if let Some(e) = report.error_str {
                return Err(go_err(e));
            }
            for r in report.reports.unwrap_or_default() {
                agg.borrow_mut().add_report(r);
                i += 1;
            }
        }
        Ok(())
    };
    main.await?;
    Ok(None)
}

/// Register the three scanner and three fixer workflow types (Go registers
/// all of them globally on every shardscanner worker).
pub fn register(reg: &mut Registry) {
    for t in super::hooks::ScanType::ALL {
        let name = t.scanner_wf_type();
        reg.register_workflow(name, move |ctx, input| async move {
            let params: ScannerWorkflowParams = decode(&input).map_err(go_err)?;
            scanner_workflow(ctx, name, params).await
        });
        let name = t.fixer_wf_type();
        reg.register_workflow(name, move |ctx, input| async move {
            let params: FixerWorkflowParams = decode(&input).map_err(go_err)?;
            fixer_workflow(ctx, name, params).await
        });
    }
}

#[cfg(test)]
mod tests {
    use super::get_batch_indices;

    #[test]
    fn batch_indices_match_go() {
        assert_eq!(get_batch_indices(2, 3, 10, 0), vec![vec![0, 3], vec![6, 9]]);
        assert_eq!(get_batch_indices(2, 3, 10, 1), vec![vec![1, 4], vec![7]]);
        assert_eq!(get_batch_indices(0, 2, 5, 0), vec![vec![0, 2, 4]]);
        assert!(get_batch_indices(5, 4, 3, 3).is_empty());
    }
}
