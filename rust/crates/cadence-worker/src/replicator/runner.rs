//! Go `replicator.Replicator` + `domainReplicationProcessor` runtime: one
//! processor per remote cluster polls the remote admin API for domain
//! replication tasks, applies them through the domain manager and dead-letters
//! failures to the domain replication DLQ.
use std::sync::Arc;
use std::time::{Duration, Instant};

use cadence_api::{enums::ReplicationTaskType, types::ReplicationTask};
use cadence_common::backoff::{ExponentialRetryPolicy, Retrier};
use cadence_persistence::domains::{FrontendDomainError, FrontendDomainManager};
use cadence_persistence::history_contract::PersistenceError;
use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;
use cadence_persistence::semaphores::{SemaphoreError, SemaphorePersistence};
use cadence_proto::admin::admin_api_client::AdminApiClient;
use rand::Rng;
use tokio::sync::watch;
use tonic::transport::Channel;

use super::domain_replication_processor::{
    is_transient_retryable_error, jit_int64_with_addon, require_domain_attributes, ApplyErrorKind,
    Cursor, FETCH_TASK_REQUEST_TIMEOUT, POLL_INTERVAL, POLL_TIMER_JITTER_COEFFICIENT,
    TASK_PROCESSOR_ERROR_RETRY_BACKOFF_COEFFICIENT, TASK_PROCESSOR_ERROR_RETRY_WAIT,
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
    pub semaphores: Arc<dyn SemaphorePersistence>,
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
async fn throttle_retry<T, E, F>(
    max_retry: Duration,
    mut op: impl FnMut() -> F,
    retryable: impl Fn(&E) -> bool,
    throttled: impl Fn(&E) -> bool,
    mut shutdown: Option<&mut watch::Receiver<bool>>,
) -> Result<T, E>
where
    F: std::future::Future<Output = Result<T, E>>,
{
    let mut retry = Retrier::new(
        ExponentialRetryPolicy::new(TASK_PROCESSOR_ERROR_RETRY_WAIT)
            .with_backoff_coefficient(TASK_PROCESSOR_ERROR_RETRY_BACKOFF_COEFFICIENT)
            .with_expiration_interval(max_retry),
    );
    let mut throttle = Retrier::new(
        ExponentialRetryPolicy::new(Duration::from_secs(1))
            .with_expiration_interval(Duration::ZERO),
    );
    let mut previous = None;
    loop {
        let error = match op().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if !retryable(&error) {
            return Err(previous.unwrap_or(error));
        }
        let delay = {
            let mut rng = rand::thread_rng();
            let Some(delay) = retry.next_backoff(&mut rng) else {
                return Err(previous.unwrap_or(error));
            };
            if throttled(&error) {
                delay.max(throttle.next_backoff(&mut rng).unwrap_or_default())
            } else {
                delay
            }
        };
        if let Some(shutdown) = shutdown.as_deref_mut() {
            tokio::select! {
                _ = shutdown.wait_for(|stopped| *stopped) => return Err(previous.unwrap_or(error)),
                _ = tokio::time::sleep(delay) => {}
            }
        } else {
            tokio::time::sleep(delay).await;
        }
        previous = Some(error);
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
    cadence_persistence::domains::encode_replication_task(task)
}

async fn fetch(
    client: &mut AdminApiClient<Channel>,
    current_cluster: &str,
    cursor: Cursor,
) -> Result<(Vec<ReplicationTask>, i64), String> {
    let mut request =
        tonic::Request::new(cadence_proto::admin::GetDomainReplicationMessagesRequest {
            last_retrieved_message_id: Some(cursor.last_retrieved_message_id),
            last_processed_message_id: Some(cursor.last_processed_message_id),
            cluster_name: current_cluster.to_owned(),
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
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Cursor, String> {
    for task in &tasks {
        use crate::metrics as m;
        let manager = deps.manager.clone();
        let attrs = task.domain_task_attributes.clone();
        let is_semaphore = task.task_type == Some(ReplicationTaskType::SemaphoreMetadata);
        let sink = deps.metrics.clone();
        let applied = throttle_retry(
            deps.max_retry,
            || async {
                // Go handleDomainReplicationTask.
                m::inc_counter(
                    sink.as_ref(),
                    m::DOMAIN_REPLICATION_TASK_SCOPE,
                    m::REPLICATOR_MESSAGES,
                    &[],
                );
                let started = Instant::now();
                let result = if is_semaphore {
                    cadence_service_core::handlers::apply_semaphore_metadata_task(
                        deps.semaphores.as_ref(),
                        task.semaphore_metadata_task_attributes.as_ref(),
                    )
                    .await
                    .map_err(|error| match error {
                        SemaphoreError::Invalid(message) => FrontendDomainError::Invalid(message),
                        SemaphoreError::Throttled(message) => FrontendDomainError::Busy(message),
                        error => FrontendDomainError::Persistence(error.to_string()),
                    })
                } else {
                    match &attrs {
                        Some(a) => execute(manager.as_ref(), a),
                        None => Err(FrontendDomainError::Invalid(
                            super::domain_replication_processor::MISSING_DOMAIN_ATTRIBUTE_MESSAGE
                                .into(),
                        )),
                    }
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
            |e| matches!(e, FrontendDomainError::Busy(_)),
            Some(&mut *shutdown),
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
            || async {
                let domain_tag = [("domain", if domain_name.is_empty() {
                    "_unknown_"
                } else {
                    domain_name.as_str()
                })];
                let tags = if is_semaphore {
                    if task.semaphore_metadata_task_attributes.is_none() {
                        return Err(PersistenceError::Internal(
                            "Semaphore replication task does not set semaphore metadata task attribute".into(),
                        ));
                    }
                    &[][..]
                } else {
                    require_domain_attributes(task.domain_task_attributes.as_ref())
                        .map_err(|error| PersistenceError::Internal(error.into()))?;
                    &domain_tag[..]
                };
                m::inc_counter(
                    sink.as_ref(),
                    m::DOMAIN_REPLICATION_TASK_SCOPE,
                    m::DOMAIN_REPLICATION_ENQUEUE_DLQ_COUNT,
                    tags,
                );
                persistence.enqueue_domain_replication_dlq_message_typed(payload.clone())
            },
            |_| true,
            |error| matches!(error, PersistenceError::ServiceBusy(_)),
            None,
        )
        .await;
        if let Err(e) = dlq {
            m::inc_counter(
                sink.as_ref(),
                m::DOMAIN_REPLICATION_TASK_SCOPE,
                m::REPLICATOR_DLQ_FAILURES,
                &[],
            );
            return Err(e.to_string());
        }
    }
    Ok(Cursor {
        last_processed_message_id: last,
        last_retrieved_message_id: last,
    })
}

/// Go processor loop: poll, check ownership, fetch, apply, advance cursor.
pub async fn run_processor(deps: ProcessorDeps, mut shutdown: watch::Receiver<bool>) {
    let endpoint = match crate::client::endpoint_with_user_agent(&deps.remote_endpoint) {
        Ok(endpoint) => endpoint,
        Err(error) => {
            eprintln!(
                "domain replication: invalid endpoint for {}: {error}",
                deps.source_cluster
            );
            return;
        }
    };
    let channel = endpoint.timeout(FETCH_TASK_REQUEST_TIMEOUT).connect_lazy();
    let mut client = AdminApiClient::new(channel);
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
        let fetched = tokio::select! {
            _ = shutdown.changed() => return,
            result = fetch(&mut client, &deps.current_cluster, cursor) => result,
        };
        match fetched {
            Ok((tasks, last)) => match process_batch(&deps, tasks, last, &mut shutdown).await {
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

/// Go `startReplicator`: run one processor per remote cluster using shared
/// worker resources.
pub fn start(
    svc: &cadence_service_core::config::Config,
    stores: &crate::persistence::WorkerStores,
    membership: Arc<crate::membership::WorkerMembership>,
    max_retry: Duration,
    enable_audit: Arc<dyn Fn() -> bool + Send + Sync>,
    metrics: crate::metrics::Sink,
    shutdown: watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let current = svc
        .cluster_metadata
        .as_ref()
        .or(svc.legacy_cluster_metadata.as_ref())
        .map(|m| m.current_cluster_name.clone())
        .unwrap_or_default();
    let remotes = crate::service::remote_endpoints(svc);
    let semaphores = stores
        .raw
        .history_dynamodb
        .as_ref()
        .map(|dynamo| dynamo.semaphores.clone())
        .or_else(|| {
            #[cfg(feature = "mongodb")]
            {
                stores
                    .raw
                    .history_mongodb
                    .as_ref()
                    .map(|mongo| mongo.semaphores.clone() as Arc<dyn SemaphorePersistence>)
            }
            #[cfg(not(feature = "mongodb"))]
            {
                None
            }
        })
        .or_else(|| {
            stores
                .raw
                .history_cassandra
                .as_ref()
                .map(|cassandra| cassandra.semaphores.clone())
        })
        .unwrap_or_else(|| {
            Arc::new(cadence_persistence::SqlUnsupportedSemaphorePersistence)
                as Arc<dyn SemaphorePersistence>
        });
    let persistence = &stores.domain_metadata;
    let mut handles = Vec::new();
    let manager: Arc<dyn FrontendDomainManager> = Arc::new(
        cadence_persistence::domains::PersistedFrontendDomainManager::new(
            cadence_persistence::domains::InMemoryDomainStore::new(),
            persistence.clone(),
            Arc::new(|| "thriftrw".to_string()),
        )
        .with_audit_logging(enable_audit),
    );
    let owns: OwnershipFn = Arc::new(move |key: &str| {
        membership.lookup_n(key, 1).is_ok_and(|hosts| {
            super::domain_replication_processor::owns_source_cluster(
                hosts[0].identity(),
                membership.local_identity(),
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
            semaphores: semaphores.clone(),
            max_retry,
            metrics: metrics.clone(),
        };
        handles.push(tokio::spawn(run_processor(deps, shutdown.clone())));
    }
    handles
}

/// Ringpop service name of the worker role.
pub const WORKER_SERVICE: &str = crate::membership::WORKER_SERVICE;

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

    #[derive(Debug, Default)]
    struct FaultingDlq {
        failures: std::sync::Mutex<std::collections::VecDeque<PersistenceError>>,
        payloads: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl DomainMetadataPersistence for FaultingDlq {
        fn metadata_version(&self) -> Result<i64, String> {
            unreachable!("the DLQ fixture only writes the queue")
        }

        fn create_domain(
            &self,
            _: &cadence_persistence::matching_domain_metadata::MatchingDomainMetadata,
            _: i64,
        ) -> Result<(), String> {
            unreachable!("the DLQ fixture only writes the queue")
        }

        fn update_domain(
            &self,
            _: &cadence_persistence::matching_domain_metadata::MatchingDomainMetadata,
            _: i64,
        ) -> Result<(), String> {
            unreachable!("the DLQ fixture only writes the queue")
        }

        fn delete_domain(&self, _: &str) -> Result<(), String> {
            unreachable!("the DLQ fixture only writes the queue")
        }

        fn enqueue_domain_replication_dlq_message_typed(
            &self,
            payload: Vec<u8>,
        ) -> Result<i64, PersistenceError> {
            if let Some(error) = self.failures.lock().unwrap().pop_front() {
                return Err(error);
            }
            self.payloads.lock().unwrap().push(payload);
            Ok(0)
        }
    }

    #[tokio::test]
    async fn replication_dlq_failure_prevents_cursor_advance_and_busy_redelivery_throttles() {
        let persistence = Arc::new(FaultingDlq {
            failures: std::sync::Mutex::new(std::collections::VecDeque::from([
                PersistenceError::Internal("write failed".into()),
                PersistenceError::ServiceBusy("busy one".into()),
                PersistenceError::ServiceBusy("busy two".into()),
            ])),
            ..Default::default()
        });
        let metrics =
            Arc::new(cadence_service_core::matching_metrics::RecordingMetricSink::default());
        let mut deps = ProcessorDeps {
            current_cluster: "destination".into(),
            source_cluster: "source".into(),
            remote_endpoint: String::new(),
            owns: Arc::new(|_| true),
            manager: Arc::new(cadence_persistence::domains::InMemoryDomainStore::new()),
            persistence: persistence.clone(),
            semaphores: Arc::new(cadence_persistence::SqlUnsupportedSemaphorePersistence),
            max_retry: Duration::from_millis(100),
            metrics: metrics.clone(),
        };
        // Missing domain operation is terminal for apply, but the task still
        // has domain attributes and can be written to the DLQ.
        let task = ReplicationTask {
            domain_task_attributes: Some(Default::default()),
            ..Default::default()
        };
        let (_stop, mut shutdown) = watch::channel(false);
        let failed = process_batch(&deps, vec![task.clone()], 7, &mut shutdown).await;
        assert!(failed.unwrap_err().contains("write failed"));
        assert!(persistence.payloads.lock().unwrap().is_empty());

        deps.max_retry = Duration::from_secs(10);
        let start = Instant::now();
        assert_eq!(
            process_batch(&deps, vec![task.clone()], 7, &mut shutdown)
                .await
                .unwrap(),
            Cursor {
                last_processed_message_id: 7,
                last_retrieved_message_id: 7,
            }
        );
        assert!(start.elapsed() >= Duration::from_millis(2400));
        assert_eq!(*persistence.payloads.lock().unwrap(), [encode_task(&task)]);
        let events = metrics.events();
        let enqueue = events
            .iter()
            .filter(|event| event.name == crate::metrics::DOMAIN_REPLICATION_ENQUEUE_DLQ_COUNT);
        assert_eq!(enqueue.count(), 4);
        assert_eq!(
            events
                .iter()
                .filter(|event| event.name == crate::metrics::REPLICATOR_DLQ_FAILURES)
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn throttle_retry_stops_on_non_retryable() {
        let mut n = 0;
        let r: Result<(), FrontendDomainError> = throttle_retry(
            Duration::from_secs(10),
            || {
                n += 1;
                std::future::ready(Err(FrontendDomainError::Invalid("bad".into())))
            },
            |e| is_transient_retryable_error(error_kind(e)),
            |_| false,
            None,
        )
        .await;
        assert!(r.is_err());
        assert_eq!(n, 1);
    }

    #[tokio::test]
    async fn throttle_retry_prefers_previous_error_after_retry() {
        let mut errors = ["busy", "invalid"].into_iter();
        let result: Result<(), _> = throttle_retry(
            Duration::from_secs(10),
            || std::future::ready(Err(errors.next().unwrap())),
            |error| *error == "busy",
            |error| *error == "busy",
            None,
        )
        .await;
        assert_eq!(result, Err("busy"));
        assert_eq!(errors.next(), None);
    }
}
