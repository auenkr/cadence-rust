//! Go `replicator.Replicator` + `domainReplicationProcessor` runtime: one
//! processor per remote cluster polls the remote admin API for domain
//! replication tasks, applies them through the domain manager and dead-letters
//! failures to the domain replication DLQ.
use std::sync::Arc;
use std::time::{Duration, Instant};

use cadence_api::types::ReplicationTask;
use cadence_persistence::domains::{FrontendDomainError, FrontendDomainManager};
use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;
use cadence_proto::admin::admin_api_client::AdminApiClient;
use rand::Rng;
use tokio::sync::watch;

use super::domain_replication_processor::{
    is_transient_retryable_error, jit_int64_with_addon, require_domain_attributes, ApplyErrorKind,
    Cursor, FETCH_TASK_REQUEST_TIMEOUT, POLL_INTERVAL, POLL_TIMER_JITTER_COEFFICIENT,
    TASK_PROCESSOR_ERROR_RETRY_WAIT,
};

/// True when this host owns `key` (source cluster) on the worker ring.
pub type OwnershipFn = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub struct ProcessorDeps {
    pub current_cluster: String,
    pub source_cluster: String,
    pub remote_endpoint: String,
    pub owns: OwnershipFn,
    pub manager: Arc<dyn FrontendDomainManager>,
    pub persistence: Arc<dyn DomainMetadataPersistence>,
    pub max_retry: Duration,
    pub metrics: crate::metrics::Sink,
}

/// Go `getWaitDuration`: 1s jittered by 0.2.
fn wait_duration() -> Duration {
    let input = POLL_INTERVAL.as_nanos() as i64;
    let base = (input as f64 * (1.0 - POLL_TIMER_JITTER_COEFFICIENT)) as i64;
    let addon = rand::thread_rng().gen_range(0..2 * (input - base));
    Duration::from_nanos(jit_int64_with_addon(input, POLL_TIMER_JITTER_COEFFICIENT, addon) as u64)
}

/// Go `throttleRetry` with initial 1s, coefficient 1, expiry `max_retry`.
async fn throttle_retry<T, E>(
    max_retry: Duration,
    mut op: impl FnMut() -> Result<T, E>,
    retryable: impl Fn(&E) -> bool,
) -> Result<T, E> {
    let deadline = Instant::now() + max_retry;
    loop {
        match op() {
            Ok(v) => return Ok(v),
            Err(e) => {
                if !retryable(&e) || Instant::now() + TASK_PROCESSOR_ERROR_RETRY_WAIT > deadline {
                    return Err(e);
                }
                tokio::time::sleep(TASK_PROCESSOR_ERROR_RETRY_WAIT).await;
            }
        }
    }
}

fn error_kind(e: &FrontendDomainError) -> ApplyErrorKind {
    match e {
        FrontendDomainError::Invalid(_) => ApplyErrorKind::BadRequest,
        _ => ApplyErrorKind::Other,
    }
}

/// Go `domain.ReplicationTaskExecutor.Execute`: the manager's cache is
/// warmed from persistence first so updates see the stored row.
pub fn execute(
    manager: &dyn FrontendDomainManager,
    task: &cadence_api::types::DomainTaskAttributes,
) -> Result<(), FrontendDomainError> {
    let _ = manager.describe(&cadence_api::service_types::DescribeDomainRequest {
        name: None,
        uuid: Some(task.id.clone()),
    });
    manager.apply_replication_task(task)
}

/// ThriftRW (0x59 preamble) encoding used by Go's DLQ `PublishToDLQ`.
pub fn encode_task(task: &ReplicationTask) -> Vec<u8> {
    use cadence_thrift::{protocol::Writer, value::write_struct, ToThrift};
    let mut writer = Writer::new();
    write_struct(&mut writer, &task.to_thrift());
    let body = writer.into_bytes();
    let mut out = Vec::with_capacity(1 + body.len());
    out.push(0x59);
    out.extend_from_slice(&body);
    out
}

async fn fetch(
    deps: &ProcessorDeps,
    cursor: Cursor,
) -> Result<(Vec<ReplicationTask>, i64), String> {
    let mut client = AdminApiClient::connect(deps.remote_endpoint.clone())
        .await
        .map_err(|e| e.to_string())?;
    let mut request =
        tonic::Request::new(cadence_proto::admin::GetDomainReplicationMessagesRequest {
            last_retrieved_message_id: Some(cursor.last_retrieved_message_id),
            last_processed_message_id: Some(cursor.last_processed_message_id),
            cluster_name: deps.current_cluster.clone(),
        });
    request.set_timeout(FETCH_TASK_REQUEST_TIMEOUT);
    for (k, v) in [
        ("rpc-service", "cadence-frontend"),
        ("rpc-caller", "cadence-worker"),
        ("rpc-encoding", "proto"),
    ] {
        request
            .metadata_mut()
            .insert(k, tonic::metadata::MetadataValue::from_static(v));
    }
    cadence_service_core::header_forwarding::apply_caller_type(request.metadata_mut());
    let response = client
        .get_domain_replication_messages(request)
        .await
        .map_err(|s| s.message().to_string())?
        .into_inner();
    let Some(messages) = response.messages else {
        return Ok((Vec::new(), cursor.last_retrieved_message_id));
    };
    let converted = cadence_service_core::replication_convert::replication_messages_in(messages)?;
    Ok((
        converted.replication_tasks,
        converted.last_retrieved_message_id,
    ))
}

/// Go `handleDomainReplicationTasks`: apply in order, dead-letter failures,
/// keep the old cursor if a DLQ publish fails.
async fn process_batch(
    deps: &ProcessorDeps,
    tasks: Vec<ReplicationTask>,
    last: i64,
) -> Result<Cursor, String> {
    for task in &tasks {
        use crate::metrics as m;
        let manager = deps.manager.clone();
        let attrs = task.domain_task_attributes.clone();
        let sink = deps.metrics.clone();
        let applied = throttle_retry(
            deps.max_retry,
            || {
                // Go handleDomainReplicationTask.
                m::inc_counter(
                    sink.as_ref(),
                    m::DOMAIN_REPLICATION_TASK_SCOPE,
                    m::REPLICATOR_MESSAGES,
                    &[],
                );
                let started = Instant::now();
                let result = match &attrs {
                    Some(a) => execute(manager.as_ref(), a),
                    None => Err(FrontendDomainError::Invalid(
                        super::domain_replication_processor::MISSING_DOMAIN_ATTRIBUTE_MESSAGE
                            .into(),
                    )),
                };
                if result.is_err() {
                    m::inc_counter(
                        sink.as_ref(),
                        m::DOMAIN_REPLICATION_TASK_SCOPE,
                        m::REPLICATOR_FAILURES,
                        &[],
                    );
                }
                m::record_timer_and_histogram(
                    sink.as_ref(),
                    m::DOMAIN_REPLICATION_TASK_SCOPE,
                    m::REPLICATOR_LATENCY,
                    m::REPLICATOR_LATENCY_NS,
                    started.elapsed(),
                );
                result
            },
            |e| is_transient_retryable_error(error_kind(e)),
        )
        .await;
        if applied.is_ok() {
            continue;
        }
        let payload = encode_task(task);
        let persistence = deps.persistence.clone();
        let domain_name = task
            .domain_task_attributes
            .as_ref()
            .and_then(|a| a.info.as_ref())
            .map(|i| i.name.clone())
            .unwrap_or_default();
        // Go putDomainReplicationTaskToDLQ inside throttleRetry.Do.
        let dlq = throttle_retry(
            deps.max_retry,
            || {
                require_domain_attributes(task.domain_task_attributes.as_ref())
                    .map_err(str::to_string)?;
                m::inc_counter(
                    sink.as_ref(),
                    m::DOMAIN_REPLICATION_TASK_SCOPE,
                    m::DOMAIN_REPLICATION_ENQUEUE_DLQ_COUNT,
                    &[("domain", &domain_name)],
                );
                persistence.enqueue_domain_replication_dlq_message(payload.clone())
            },
            |_| true,
        )
        .await;
        if let Err(e) = dlq {
            m::inc_counter(
                sink.as_ref(),
                m::DOMAIN_REPLICATION_TASK_SCOPE,
                m::REPLICATOR_DLQ_FAILURES,
                &[],
            );
            return Err(e);
        }
    }
    Ok(Cursor {
        last_processed_message_id: last,
        last_retrieved_message_id: last,
    })
}

/// Go processor loop: poll, check ownership, fetch, apply, advance cursor.
pub async fn run_processor(deps: ProcessorDeps, mut shutdown: watch::Receiver<bool>) {
    let mut cursor = Cursor::default();
    loop {
        tokio::select! {
            _ = tokio::time::sleep(wait_duration()) => {}
            _ = shutdown.changed() => return,
        }
        if *shutdown.borrow() {
            return;
        }
        if !(deps.owns)(&deps.source_cluster) {
            continue;
        }
        match fetch(&deps, cursor).await {
            Ok((tasks, last)) => match process_batch(&deps, tasks, last).await {
                Ok(next) => cursor = next,
                Err(e) => eprintln!(
                    "domain replication: {} batch failed: {e}",
                    deps.source_cluster
                ),
            },
            Err(e) => eprintln!(
                "domain replication: fetch from {} failed: {e}",
                deps.source_cluster
            ),
        }
    }
}

/// Go `startReplicator`: join the worker ring, open the domain store and run
/// one processor per remote cluster.
pub async fn start(
    svc: &cadence_service_core::config::Config,
    max_retry: Duration,
    enable_audit: Arc<dyn Fn() -> bool + Send + Sync>,
    metrics: crate::metrics::Sink,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>> {
    use cadence_matching::matching_peer_provider::MatchingPeerProvider;
    use cadence_matching::matching_ringpop_provider::MatchingRingpopProvider;
    use std::net::{IpAddr, SocketAddr};

    let current = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .map(|m| m.current_cluster_name.clone())
        .unwrap_or_default();
    let remotes = crate::service::remote_endpoints(svc);
    let rpc = svc
        .services
        .get("worker")
        .map(|s| s.rpc.clone())
        .unwrap_or_default();
    let ip: IpAddr = if rpc.bind_on_ip.is_empty() {
        "127.0.0.1".parse()?
    } else {
        rpc.bind_on_ip.parse()?
    };
    let port = if rpc.port > 0 { rpc.port } else { 7939 };
    let grpc_port = if rpc.grpc_port > 0 {
        rpc.grpc_port
    } else {
        7839
    };
    let addr = SocketAddr::new(ip, port);
    let provider = Arc::new(MatchingRingpopProvider::new(
        svc.ringpop.clone(),
        WORKER_SERVICE,
        addr,
        grpc_port,
    )?);
    let handler = provider.handler();
    let mut handles = vec![tokio::spawn(async move {
        if let Err(e) = cadence_matching::tchannel::serve_ringpop(addr, handler).await {
            eprintln!("worker ringpop listener stopped: {e}");
        }
    })];
    provider
        .start()
        .await
        .map_err(|e| anyhow::anyhow!("starting worker Ringpop membership: {e}"))?;

    let persistence = crate::persistence::open_async(svc).await?.domain_metadata;
    let manager: Arc<dyn FrontendDomainManager> = Arc::new(
        cadence_persistence::domains::PersistedFrontendDomainManager::new(
            cadence_persistence::domains::InMemoryDomainStore::new(),
            persistence.clone(),
            Arc::new(|| "thriftrw".to_string()),
        )
        .with_audit_logging(enable_audit),
    );
    let ring_provider = provider.clone();
    let owns: OwnershipFn = Arc::new(move |key: &str| {
        let hosts = ring_provider
            .snapshot()
            .members
            .iter()
            .filter_map(|m| m.matching_host(WORKER_SERVICE))
            .collect::<Vec<_>>();
        let ring = cadence_common::membership::Ring::new(hosts);
        ring.lookup(key).is_some_and(|h| {
            super::domain_replication_processor::owns_source_cluster(
                h.identity(),
                ring_provider.local_identity(),
            )
        })
    });
    for (source, endpoint) in remotes {
        let deps = ProcessorDeps {
            current_cluster: current.clone(),
            source_cluster: source,
            remote_endpoint: endpoint,
            owns: owns.clone(),
            manager: manager.clone(),
            persistence: persistence.clone(),
            max_retry,
            metrics: metrics.clone(),
        };
        handles.push(tokio::spawn(run_processor(deps, shutdown.clone())));
    }
    Ok(handles)
}

/// Ringpop service name of the worker role.
pub const WORKER_SERVICE: &str = "cadence-worker";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dlq_payload_has_thriftrw_preamble() {
        let bytes = encode_task(&ReplicationTask::default());
        assert_eq!(bytes[0], 0x59);
    }

    #[test]
    fn wait_duration_within_jitter() {
        for _ in 0..100 {
            let d = wait_duration();
            assert!(d >= Duration::from_millis(800) && d < Duration::from_millis(1200));
        }
    }

    #[tokio::test]
    async fn throttle_retry_stops_on_non_retryable() {
        let mut n = 0;
        let r: Result<(), FrontendDomainError> = throttle_retry(
            Duration::from_secs(10),
            || {
                n += 1;
                Err(FrontendDomainError::Invalid("bad".into()))
            },
            |e| is_transient_retryable_error(error_kind(e)),
        )
        .await;
        assert!(r.is_err());
        assert_eq!(n, 1);
    }
}
