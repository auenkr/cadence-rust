//! Go `scanner/history/scavenger.go` and `HistoryScavengerActivity`:
//! deletes history branches whose workflow no longer exists.
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cadence_persistence::history_contract::{
    GoHistoryV2Store, HistoryBranchRequest, PersistenceError,
};
use cadence_persistence::matching_domain_metadata::DomainReadError;
use tokio::sync::{mpsc, Mutex};

use super::persistence_metrics::Request;
use crate::metrics::{self, Sink};
use crate::sdk::activity::{ActivityContext, ActivityFailure, ActivityOutput};

pub const RPS_PER_CONCURRENCY: i64 = 50;
pub const PAGE_SIZE: usize = 1000;
pub const SCOPE: &str = "historyscavenger";

/// Go `ScavengerHeartbeatDetails` (JSON via the default data converter).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct ScavengerHeartbeatDetails {
    #[serde(with = "b64")]
    pub next_page_token: Vec<u8>,
    pub current_page: i64,
    pub skip_count: i64,
    pub error_count: i64,
    pub succ_count: i64,
}

mod b64 {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        if v.is_empty() {
            s.serialize_none()
        } else {
            s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let o: Option<String> = Option::deserialize(d)?;
        match o {
            None => Ok(Vec::new()),
            Some(s) => base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// Go `getHistoryCleanupThreshold`.
pub fn history_cleanup_threshold(max_retention_days: i64) -> Duration {
    Duration::from_secs(60 * 60 * 24 * max_retention_days.max(0) as u64 * 2)
}

/// Go `persistence.SplitHistoryGarbageCleanupInfo`.
pub fn split_history_garbage_cleanup_info(info: &str) -> Result<(String, String, String), String> {
    let ss: Vec<&str> = info.split(':').collect();
    if ss.len() < 3 {
        return Err(format!("not able to split info for  {info}"));
    }
    let domain_id = ss[0];
    let run_id = ss[ss.len() - 1];
    let workflow_end = info.len() - run_id.len() - 1;
    Ok((
        domain_id.to_string(),
        info[domain_id.len() + 1..workflow_end].to_string(),
        run_id.to_string(),
    ))
}

/// Outcome of Go `DescribeMutableState`.
#[derive(Debug)]
pub enum DescribeError {
    EntityNotExists,
    Other(String),
}

pub type DescribeFn = Arc<
    dyn Fn(
            String,
            String,
            String,
            Option<Instant>,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), DescribeError>> + Send>>
        + Send
        + Sync,
>;

/// Go `rate.NewLimiter(rps, rps)` token bucket with `Wait`.
pub struct Limiter {
    rps: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl Limiter {
    pub fn new(rps: i64) -> Self {
        let r = rps.max(0) as f64;
        Self {
            rps: r,
            burst: r,
            state: Mutex::new((r, Instant::now())),
        }
    }
    pub async fn wait(&self) -> Result<(), String> {
        if self.burst < 1.0 {
            return Err(format!(
                "rate: Wait(n=1) exceeds limiter's burst {}",
                self.burst
            ));
        }
        loop {
            let delay = {
                let mut st = self.state.lock().await;
                let now = Instant::now();
                st.0 = (st.0 + now.duration_since(st.1).as_secs_f64() * self.rps).min(self.burst);
                st.1 = now;
                if st.0 >= 1.0 {
                    st.0 -= 1.0;
                    return Ok(());
                }
                Duration::from_secs_f64((1.0 - st.0) / self.rps)
            };
            tokio::time::sleep(delay).await;
        }
    }
}

pub struct Deps {
    pub db: Arc<dyn GoHistoryV2Store>,
    pub describe: DescribeFn,
    pub domain_name: super::tasklist_scavenger::DomainNameFn,
    pub metrics: Sink,
    pub manual_latency_histogram: bool,
    pub max_retention_days: Arc<dyn Fn() -> i64 + Send + Sync>,
}

struct Task {
    domain_id: String,
    workflow_id: String,
    run_id: String,
    tree_id: String,
    branch_id: String,
}

/// Go `Scavenger.Run`. `heartbeat` is called with the current details.
pub async fn run<H, HF>(
    deps: Arc<Deps>,
    rps: i64,
    mut hbd: ScavengerHeartbeatDetails,
    heartbeat: H,
    ctx: &ActivityContext,
) -> Result<ScavengerHeartbeatDetails, (ScavengerHeartbeatDetails, String)>
where
    H: Fn(ScavengerHeartbeatDetails) -> HF + Send + Sync + Clone + 'static,
    HF: std::future::Future<Output = ()> + Send + 'static,
{
    let (task_tx, task_rx) = mpsc::channel::<Task>(PAGE_SIZE);
    let (resp_tx, mut resp_rx) = mpsc::channel::<Result<(), String>>(PAGE_SIZE);
    let task_rx = Arc::new(Mutex::new(task_rx));
    let limiter = Arc::new(Limiter::new(rps));
    let concurrency = rps / RPS_PER_CONCURRENCY + 1;
    let current = Arc::new(std::sync::Mutex::new(hbd.clone()));
    let mut processors = Vec::new();
    for _ in 0..concurrency {
        let rx = task_rx.clone();
        let tx = resp_tx.clone();
        let deps = deps.clone();
        let limiter = limiter.clone();
        let hb = heartbeat.clone();
        let current = current.clone();
        let ctx = ctx.clone();
        processors.push(tokio::spawn(async move {
            loop {
                let task = { rx.lock().await.recv().await };
                let Some(task) = task else { return };
                let snapshot = current.lock().unwrap().clone();
                hb(snapshot).await;
                let r = tokio::select! {
                    biased;
                    _ = ctx.done() => return,
                    result = process_task(&deps, &limiter, &task, ctx.deadline()) => result,
                };
                if tx.send(r).await.is_err() {
                    return;
                }
            }
        }));
    }
    drop(resp_tx);
    let result = loop {
        let request = Request {
            operation: "GetAllHistoryTreeBranches",
            domain: None,
            is_retry: false,
        };
        request.started(&deps.metrics);
        let started = Instant::now();
        let result = tokio::select! {
            biased;
            error = ctx.done() => break Err(error.to_owned()),
            result = deps.db.get_all_history_tree_branches(
                0, PAGE_SIZE as i32, hbd.next_page_token.clone()
            ) => result,
        };
        request.finished(
            &deps.metrics,
            started.elapsed(),
            result.as_ref().err().map(Into::into),
            deps.manual_latency_histogram,
        );
        let page = match result {
            Ok(p) => p,
            Err(error) => break Err(history_error_text(error)),
        };
        // Go ByteSize counts two slice headers and 72 bytes per branch
        // (three string headers and time.Time on amd64) plus the payload.
        let bytes = 48
            + page.next_page_token.len() as u64
            + page
                .branches
                .iter()
                .map(|br| 72 + (br.tree_id.len() + br.branch_id.len() + br.info.len()) as u64)
                .sum::<u64>();
        super::persistence_metrics::record_list_response(
            &deps.metrics,
            request.operation,
            page.branches.len(),
            bytes,
        );
        let mut batch_count = page.branches.len();
        let mut skips = 0;
        let mut errors_on_splitting = 0;
        for br in &page.branches {
            let threshold =
                SystemTime::now() - history_cleanup_threshold((deps.max_retention_days)());
            let fork = UNIX_EPOCH + Duration::from_nanos(br.fork_time_unix_nanos.max(0) as u64);
            if threshold < fork {
                batch_count -= 1;
                skips += 1;
                metrics::inc_counter(&*deps.metrics, SCOPE, "scavenger_skips", &[]);
                continue;
            }
            let (domain_id, workflow_id, run_id) = match split_history_garbage_cleanup_info(
                &br.info,
            ) {
                Ok(v) => v,
                Err(_) => {
                    batch_count -= 1;
                    errors_on_splitting += 1;
                    eprintln!(
                        "scavenger: unable to parse the history cleanup info tree={} branch={} info={}",
                        br.tree_id, br.branch_id, br.info
                    );
                    metrics::inc_counter(&*deps.metrics, SCOPE, "scavenger_errors", &[]);
                    continue;
                }
            };
            let t = Task {
                domain_id,
                workflow_id,
                run_id,
                tree_id: br.tree_id.clone(),
                branch_id: br.branch_id.clone(),
            };
            if task_tx.send(t).await.is_err() {
                break;
            }
        }
        let mut succ = 0;
        let mut errs = 0;
        let mut interrupted = None;
        while batch_count > 0 && succ + errs < batch_count {
            tokio::select! {
                biased;
                error = ctx.done() => { interrupted = Some(error); break; }
                r = resp_rx.recv() => match r {
                    Some(Ok(())) => {
                        metrics::inc_counter(&*deps.metrics, SCOPE, "scavenger_success", &[]);
                        succ += 1;
                    }
                    Some(Err(_)) => {
                        metrics::inc_counter(&*deps.metrics, SCOPE, "scavenger_errors", &[]);
                        errs += 1;
                    }
                    None => { interrupted = Some("context canceled"); break; }
                },
            }
        }
        if let Some(error) = interrupted {
            break Err(error.to_owned());
        }
        hbd.current_page += 1;
        hbd.next_page_token = page.next_page_token;
        hbd.succ_count += succ as i64;
        hbd.error_count += (errs + errors_on_splitting) as i64;
        hbd.skip_count += skips;
        *current.lock().unwrap() = hbd.clone();
        heartbeat(hbd.clone()).await;
        if hbd.next_page_token.is_empty() {
            break Ok(());
        }
    };
    drop(task_tx);
    for p in &processors {
        p.abort();
    }
    for p in processors {
        let _ = p.await;
    }
    match result {
        Ok(()) => Ok(hbd),
        Err(e) => Err((hbd, e)),
    }
}

/// Go `startTaskProcessor` body for one task.
async fn process_task(
    deps: &Deps,
    limiter: &Limiter,
    task: &Task,
    deadline: Option<Instant>,
) -> Result<(), String> {
    let log = |e: &str, what: &str| {
        eprintln!(
            "{what}: {e} domain={} wf={} run={} tree={} branch={}",
            task.domain_id, task.workflow_id, task.run_id, task.tree_id, task.branch_id
        )
    };
    if let Err(e) = limiter.wait().await {
        log(&e, "encounter error when wait for rate limiter");
        return Err(e);
    }
    match (deps.describe)(
        task.domain_id.clone(),
        task.workflow_id.clone(),
        task.run_id.clone(),
        deadline,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(DescribeError::EntityNotExists) => {
            // Go: domain-name lookup errors other than EntityNotExists fail the task.
            // Go passes the domain name only as a persistence rate-limit tag.
            let domain_name = match (deps.domain_name)(&task.domain_id) {
                Ok(n) => n,
                Err(DomainReadError::NotFound(_)) => String::new(),
                Err(DomainReadError::Other(e)) => {
                    log(
                        &e,
                        "Unexpected: Encountered error while fetching domain name",
                    );
                    return Err(e);
                }
            };
            let req = HistoryBranchRequest {
                shard_id: 1,
                tree_id: task.tree_id.clone(),
                branch_id: task.branch_id.clone(),
                ..Default::default()
            };
            let request = Request {
                operation: "DeleteHistoryBranch",
                domain: Some(&domain_name),
                is_retry: false,
            };
            request.started(&deps.metrics);
            let started = Instant::now();
            let result = deps.db.delete_history_branch(req).await;
            request.finished(
                &deps.metrics,
                started.elapsed(),
                result.as_ref().err().map(Into::into),
                deps.manual_latency_histogram,
            );
            match result {
                Ok(()) => {
                    eprintln!(
                        "deleted history garbage domain={} wf={} run={} tree={} branch={}",
                        task.domain_id, task.workflow_id, task.run_id, task.tree_id, task.branch_id
                    );
                    Ok(())
                }
                Err(e) => {
                    let e = history_error_text(e);
                    log(&e, "encounter error when deleting garbage history branch");
                    Err(e)
                }
            }
        }
        Err(DescribeError::Other(e)) => {
            log(&e, "encounter error when describing the mutable state");
            Err(e)
        }
    }
}

// Go persistence errors used by the history manager expose the message alone.
fn history_error_text(error: PersistenceError) -> String {
    match error {
        PersistenceError::ConditionFailed(message)
        | PersistenceError::EntityNotExists(message)
        | PersistenceError::InvalidPersistenceRequest(message)
        | PersistenceError::InternalDataInconsistency(message)
        | PersistenceError::InvalidArgument(message)
        | PersistenceError::Timeout(message)
        | PersistenceError::DbUnavailable(message)
        | PersistenceError::ServiceBusy(message)
        | PersistenceError::Internal(message) => message,
        PersistenceError::CallerDeadlineExpired => "context deadline exceeded".into(),
        other => other.to_string(),
    }
}

fn describe_error(status: tonic::Status) -> DescribeError {
    use tonic::Code;

    let detail = crate::parentclosepolicy_processor::detail_name(&status);
    match (status.code(), detail.as_str()) {
        (Code::NotFound, "uber.cadence.api.v1.EntityNotExistsError") => {
            DescribeError::EntityNotExists
        }
        (Code::Internal | Code::DataLoss | Code::PermissionDenied, _)
        | (Code::InvalidArgument, "" | "uber.cadence.api.v1.QueryFailedError")
        | (Code::ResourceExhausted, "uber.cadence.api.v1.ServiceBusyError")
        | (Code::NotFound, "uber.cadence.api.v1.WorkflowExecutionAlreadyCompletedError") => {
            DescribeError::Other(status.message().to_owned())
        }
        _ => DescribeError::Other(status.to_string()),
    }
}

/// gRPC `HistoryAPI.DescribeMutableState` routed by workflow ID.
pub fn grpc_describe(
    resolver: Arc<cadence_matching::matching_history_peer_resolver::MatchingHistoryPeerResolver>,
) -> DescribeFn {
    use cadence_proto::{api as p, history as h};
    Arc::new(move |domain_id, workflow_id, run_id, deadline| {
        let resolver = resolver.clone();
        Box::pin(async move {
            let peer = resolver
                .workflow(&workflow_id)
                .map_err(|s| DescribeError::Other(s.to_string()))?;
            let channel = cadence_service_core::grpc_tls::endpoint_channel(&peer, None)
                .map_err(|e| DescribeError::Other(e.to_string()))?;
            let mut client = h::history_api_client::HistoryApiClient::new(channel);
            let mut req = tonic::Request::new(h::DescribeMutableStateRequest {
                domain_id,
                workflow_execution: Some(p::WorkflowExecution {
                    workflow_id,
                    run_id,
                }),
            });
            let md = req.metadata_mut();
            md.insert(
                "rpc-service",
                tonic::metadata::MetadataValue::from_static("cadence-history"),
            );
            md.insert(
                "rpc-caller",
                tonic::metadata::MetadataValue::from_static("cadence-worker"),
            );
            md.insert(
                "rpc-encoding",
                tonic::metadata::MetadataValue::from_static("proto"),
            );
            let timeout = Duration::from_secs(30);
            req.set_timeout(deadline.map_or(timeout, |deadline| {
                timeout.min(deadline.saturating_duration_since(Instant::now()))
            }));
            client
                .describe_mutable_state(req)
                .await
                .map(|_| ())
                .map_err(describe_error)
        })
    })
}

/// Go `HistoryScavengerActivity`.
pub async fn activity(ctx: ActivityContext, deps: Arc<Deps>, rps: i64) -> ActivityOutput {
    let mut hbd = ScavengerHeartbeatDetails::default();
    if let Some(d) = ctx
        .info
        .heartbeat_details
        .as_ref()
        .filter(|d| !d.is_empty())
    {
        match crate::sdk::converter::decode::<ScavengerHeartbeatDetails>(d) {
            Ok(v) => hbd = v,
            Err(e) => {
                eprintln!("Failed to recover from last heartbeat, start over from beginning: {e}")
            }
        }
    }
    let hctx = ctx.clone();
    let hb = move |d: ScavengerHeartbeatDetails| {
        let c = hctx.clone();
        async move {
            let _ = c
                .record_heartbeat(crate::sdk::converter::encode(&d).ok())
                .await;
        }
    };
    match run(deps, rps, hbd, hb, &ctx).await {
        Ok(d) => Ok(crate::sdk::converter::encode(&d).ok()),
        Err(_) if ctx.is_cancelled() => Err(ActivityFailure::Canceled),
        Err((_, e)) => Err(ActivityFailure::generic(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_requires_cadence_not_found_details_and_renders_internal_message() {
        assert!(matches!(
            describe_error(tonic::Status::not_found("unknown procedure")),
            DescribeError::Other(_)
        ));
        assert!(matches!(
            describe_error(tonic::Status::internal("database offline")),
            DescribeError::Other(message) if message == "database offline"
        ));
    }

    #[test]
    fn split_info_like_go() {
        assert_eq!(
            split_history_garbage_cleanup_info("d:wf:with:colons:r").unwrap(),
            ("d".into(), "wf:with:colons".into(), "r".into())
        );
        assert_eq!(
            split_history_garbage_cleanup_info("d:r").unwrap_err(),
            "not able to split info for  d:r"
        );
        assert_eq!(
            history_error_text(PersistenceError::InternalDataInconsistency(
                "malformed history".into()
            )),
            "malformed history"
        );
    }

    #[test]
    fn threshold_is_twice_retention() {
        assert_eq!(
            history_cleanup_threshold(30),
            Duration::from_secs(60 * 86400)
        );
    }

    #[test]
    fn heartbeat_json_matches_go() {
        let d = ScavengerHeartbeatDetails {
            next_page_token: vec![1, 2],
            current_page: 3,
            ..Default::default()
        };
        let s = serde_json::to_string(&d).unwrap();
        assert_eq!(
            s,
            r#"{"NextPageToken":"AQI=","CurrentPage":3,"SkipCount":0,"ErrorCount":0,"SuccCount":0}"#
        );
        let back: ScavengerHeartbeatDetails = serde_json::from_str(&s).unwrap();
        assert_eq!(back, d);
    }

    #[tokio::test]
    async fn limiter_zero_rps_errors() {
        assert!(Limiter::new(0).wait().await.is_err());
        assert!(Limiter::new(5).wait().await.is_ok());
    }
}
