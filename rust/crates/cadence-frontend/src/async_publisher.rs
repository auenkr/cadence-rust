//! Production `AsyncWorkflowPublisher` (Go `api/producer_manager.go` plus the
//! async branches of `handler.go`).
#![allow(clippy::result_large_err)]

use crate::async_history::{HistoryProducer, HistoryQueue, HistoryQueueClient};
#[cfg(feature = "kafka")]
use crate::async_kafka::KafkaTransport;
use crate::async_queue::{
    resolve_domain_queue, AsyncWorkflowQueue, AsyncWorkflowQueueProvider,
    AsyncWorkflowQueueProviderFactory, PRODUCER_CACHE_MAX_COUNT, PRODUCER_CACHE_TTL_SECS,
};
use crate::handler_workflow::{AsyncWorkflowPublisher, WorkflowFuture};
use crate::handler_workflow_async::AsyncWorkflowMessage;
use cadence_api::errors::{CadenceError, InternalServiceError};
use cadence_api::types::{AsyncWorkflowConfiguration, DataBlob};
use cadence_service_core::config::{
    validate_history_async_queue_blob, validate_history_async_queue_yaml,
    AsyncWorkflowQueueProviderConfig, HISTORY_ASYNC_QUEUE_TYPE,
};
use cadence_service_core::matching_metrics::MetricSink;
#[cfg(any(feature = "kafka", test))]
use cadence_thrift::value::{write_struct, Struct, Value};
#[cfg(any(feature = "kafka", test))]
use cadence_thrift::Writer;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Go's ThriftRW async request envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProducerMessage {
    pub partition_key: String,
    pub domain_name: String,
    pub request_id: String,
    pub request_type: i32,
    pub headers: HashMap<String, Vec<u8>>,
    pub encoding: String,
    pub payload: Vec<u8>,
}

/// Versioned ThriftRW `sqlblobs.AsyncRequestMessage` (Go codec prefix 0x59).
#[cfg(any(feature = "kafka", test))]
pub(crate) fn encode_async_request_message(message: &ProducerMessage) -> Vec<u8> {
    let mut header_fields: Vec<(Value, Value)> = message
        .headers
        .iter()
        .map(|(k, v)| (Value::Bytes(k.as_bytes().to_vec()), Value::Bytes(v.clone())))
        .collect();
    header_fields.sort_by(|a, b| match (&a.0, &b.0) {
        (Value::Bytes(x), Value::Bytes(y)) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    });
    let header = Struct {
        fields: vec![(10, Value::Map(header_fields))],
    };
    let body = Struct {
        fields: vec![
            (10, Value::Bytes(message.partition_key.as_bytes().to_vec())),
            (12, Value::I32(message.request_type)),
            (14, Value::Struct(header)),
            (16, Value::Bytes(message.encoding.as_bytes().to_vec())),
            (18, Value::Bytes(message.payload.clone())),
            (20, Value::Bytes(message.domain_name.as_bytes().to_vec())),
            (22, Value::Bytes(message.request_id.as_bytes().to_vec())),
        ],
    };
    let mut writer = Writer::new();
    write_struct(&mut writer, &body);
    let mut out = vec![0x59];
    out.extend(writer.into_bytes());
    out
}

pub type ProducerFuture<'a> = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>>;

/// Synchronous-ack producer: resolves only after the broker acknowledged.
pub trait AsyncMessageProducer: Send + Sync {
    fn publish<'a>(&'a self, message: ProducerMessage) -> ProducerFuture<'a>;
    fn close(&self) -> anyhow::Result<()>;
}

pub trait AsyncProducerFactory: Send + Sync {
    fn create(
        &self,
        queue: &Arc<dyn AsyncWorkflowQueue>,
    ) -> anyhow::Result<Arc<dyn AsyncMessageProducer>>;
}

/// Domain-level lookup of the persisted async workflow configuration.
pub trait AsyncDomainConfigLookup: Send + Sync {
    fn async_config(&self, domain: &str) -> Result<AsyncWorkflowConfiguration, CadenceError>;
}

pub struct PersistenceAsyncDomainConfig {
    manager: Arc<dyn cadence_persistence::FrontendDomainManager>,
}

impl PersistenceAsyncDomainConfig {
    pub fn new(manager: Arc<dyn cadence_persistence::FrontendDomainManager>) -> Self {
        Self { manager }
    }
}

impl AsyncDomainConfigLookup for PersistenceAsyncDomainConfig {
    fn async_config(&self, domain: &str) -> Result<AsyncWorkflowConfiguration, CadenceError> {
        let described =
            self.manager
                .describe(&cadence_api::service_types::DescribeDomainRequest {
                    name: Some(domain.to_owned()),
                    ..Default::default()
                })?;
        Ok(described
            .configuration
            .and_then(|c| c.async_workflow_config)
            .unwrap_or_default())
    }
}

struct Entry {
    created: Instant,
    producer: Arc<dyn AsyncMessageProducer>,
}

/// Bounded producer cache keyed by queue ID (Go: TTL 5 min, max 100).
pub struct ProducerCache {
    ttl: Duration,
    max: usize,
    entries: Mutex<HashMap<String, Entry>>,
}

impl ProducerCache {
    pub fn new(ttl: Duration, max: usize) -> Self {
        Self {
            ttl,
            max: max.max(1),
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn go_defaults() -> Self {
        Self::new(
            Duration::from_secs(PRODUCER_CACHE_TTL_SECS),
            PRODUCER_CACHE_MAX_COUNT,
        )
    }

    pub fn len(&self) -> usize {
        self.entries.lock().map_or(0, |e| e.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get_or_create(
        &self,
        id: &str,
        create: impl FnOnce() -> anyhow::Result<Arc<dyn AsyncMessageProducer>>,
    ) -> anyhow::Result<Arc<dyn AsyncMessageProducer>> {
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| anyhow::anyhow!("producer cache poisoned"))?;
        let now = Instant::now();
        let expired: Vec<String> = entries
            .iter()
            .filter(|(_, e)| now.duration_since(e.created) >= self.ttl)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            if let Some(e) = entries.remove(&key) {
                let _ = e.producer.close();
            }
        }
        if let Some(e) = entries.get(id) {
            return Ok(e.producer.clone());
        }
        let producer = create()?;
        if entries.len() >= self.max {
            let oldest = entries
                .iter()
                .min_by_key(|(_, e)| e.created)
                .map(|(k, _)| k.clone());
            if let Some(e) = oldest.and_then(|k| entries.remove(&k)) {
                let _ = e.producer.close();
            }
        }
        entries.insert(
            id.to_owned(),
            Entry {
                created: now,
                producer: producer.clone(),
            },
        );
        Ok(producer)
    }

    pub fn close(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            for (_, e) in entries.drain() {
                let _ = e.producer.close();
            }
        }
    }
}

pub struct QueueAsyncPublisher {
    domains: Arc<dyn AsyncDomainConfigLookup>,
    provider: Arc<dyn AsyncWorkflowQueueProvider>,
    producers: Arc<dyn AsyncProducerFactory>,
    cache: ProducerCache,
}

impl QueueAsyncPublisher {
    pub fn new(
        domains: Arc<dyn AsyncDomainConfigLookup>,
        provider: Arc<dyn AsyncWorkflowQueueProvider>,
        producers: Arc<dyn AsyncProducerFactory>,
        cache: ProducerCache,
    ) -> Self {
        Self {
            domains,
            provider,
            producers,
            cache,
        }
    }

    pub fn close(&self) {
        self.cache.close();
        let _ = self.provider.close();
    }

    fn internal(error: anyhow::Error) -> CadenceError {
        CadenceError::Internal(InternalServiceError::new(error.to_string()))
    }
}

impl AsyncWorkflowPublisher for QueueAsyncPublisher {
    fn publish<'a>(&'a self, message: AsyncWorkflowMessage) -> WorkflowFuture<'a> {
        Box::pin(async move {
            let config = self.domains.async_config(&message.domain)?;
            let queue = resolve_domain_queue(self.provider.as_ref(), &message.domain, &config)?;
            let producer = self
                .cache
                .get_or_create(queue.id(), || self.producers.create(&queue))
                .map_err(Self::internal)?;
            producer
                .publish(ProducerMessage {
                    partition_key: message.partition_key,
                    domain_name: message.domain,
                    request_id: message.request_id,
                    request_type: message.request_type,
                    headers: message.headers,
                    encoding: message.encoding.to_owned(),
                    payload: message.payload,
                })
                .await
                .map_err(|error| {
                    error
                        .downcast::<CadenceError>()
                        .unwrap_or_else(Self::internal)
                })?;
            Ok(serde_json::json!({}))
        })
    }
}

/// Provider over the server's `asyncWorkflowQueues` map.
pub struct ConfiguredQueueProvider {
    providers: HashMap<String, AsyncWorkflowQueueProviderConfig>,
    factory: Arc<dyn AsyncWorkflowQueueProviderFactory>,
}

impl ConfiguredQueueProvider {
    pub fn new(
        providers: HashMap<String, AsyncWorkflowQueueProviderConfig>,
        factory: Arc<dyn AsyncWorkflowQueueProviderFactory>,
    ) -> anyhow::Result<Self> {
        for config in providers
            .values()
            .filter(|config| config.queue_type == HISTORY_ASYNC_QUEUE_TYPE)
        {
            validate_history_async_queue_yaml(config.config.as_ref())
                .map_err(anyhow::Error::msg)?;
        }
        Ok(Self { providers, factory })
    }
}

impl AsyncWorkflowQueueProvider for ConfiguredQueueProvider {
    fn get_predefined_queue(&self, name: &str) -> anyhow::Result<Arc<dyn AsyncWorkflowQueue>> {
        let config = self
            .providers
            .get(name)
            .ok_or_else(|| anyhow::anyhow!("no predefined async queue named {name}"))?;
        if config.queue_type == HISTORY_ASYNC_QUEUE_TYPE {
            return Ok(Arc::new(HistoryQueue));
        }
        self.factory
            .create(&config.queue_type, config.config.as_ref())
    }

    fn get_queue(
        &self,
        queue_type: &str,
        queue_config: Option<&DataBlob>,
    ) -> anyhow::Result<Arc<dyn AsyncWorkflowQueue>> {
        if queue_type == HISTORY_ASYNC_QUEUE_TYPE {
            validate_history_async_queue_blob(queue_config).map_err(anyhow::Error::msg)?;
            return Ok(Arc::new(HistoryQueue));
        }
        let value = match queue_config {
            Some(blob) if !blob.data.is_empty() => Some(serde_yaml::from_slice(&blob.data)?),
            _ => None,
        };
        self.factory.create(queue_type, value.as_ref())
    }

    fn close(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Fails requests for async queue types without a compiled-in transport.
pub struct UnsupportedTransport;

impl AsyncWorkflowQueueProviderFactory for UnsupportedTransport {
    fn create(
        &self,
        queue_type: &str,
        _config: Option<&serde_yaml::Value>,
    ) -> anyhow::Result<Arc<dyn AsyncWorkflowQueue>> {
        anyhow::bail!("async workflow queue type {queue_type:?} is unavailable in this build")
    }
}

impl AsyncProducerFactory for UnsupportedTransport {
    fn create(
        &self,
        queue: &Arc<dyn AsyncWorkflowQueue>,
    ) -> anyhow::Result<Arc<dyn AsyncMessageProducer>> {
        anyhow::bail!("no Rust producer transport for async queue {}", queue.id())
    }
}

struct ProductionProducerFactory {
    transport: Arc<dyn AsyncProducerFactory>,
    history_client: Option<Arc<dyn HistoryQueueClient>>,
    num_history_shards: i32,
    metrics: Arc<dyn MetricSink>,
}

impl AsyncProducerFactory for ProductionProducerFactory {
    fn create(
        &self,
        queue: &Arc<dyn AsyncWorkflowQueue>,
    ) -> anyhow::Result<Arc<dyn AsyncMessageProducer>> {
        if queue.id() == HISTORY_ASYNC_QUEUE_TYPE {
            return Ok(Arc::new(HistoryProducer::new(
                self.history_client.clone(),
                self.num_history_shards,
                self.metrics.clone(),
            )?));
        }
        self.transport.create(queue)
    }
}

pub fn production_publisher(
    domains: Arc<dyn AsyncDomainConfigLookup>,
    queues: HashMap<String, AsyncWorkflowQueueProviderConfig>,
    history_client: Option<Arc<dyn HistoryQueueClient>>,
    num_history_shards: i32,
    metrics: Arc<dyn MetricSink>,
) -> anyhow::Result<Arc<dyn AsyncWorkflowPublisher>> {
    #[cfg(feature = "kafka")]
    let transport = Arc::new(KafkaTransport::default());
    #[cfg(not(feature = "kafka"))]
    let transport = Arc::new(UnsupportedTransport);
    let provider = ConfiguredQueueProvider::new(queues, transport.clone())?;
    Ok(Arc::new(QueueAsyncPublisher::new(
        domains,
        Arc::new(provider),
        Arc::new(ProductionProducerFactory {
            transport,
            history_client,
            num_history_shards,
            metrics,
        }),
        ProducerCache::go_defaults(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_proto::history::EnqueueAsyncWorkflowMessageRequest;
    use cadence_service_core::matching_metrics::RecordingMetricSink;
    use cadence_thrift::value::read_struct;
    use cadence_thrift::Reader;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Domains(AsyncWorkflowConfiguration);
    impl AsyncDomainConfigLookup for Domains {
        fn async_config(&self, _: &str) -> Result<AsyncWorkflowConfiguration, CadenceError> {
            Ok(self.0.clone())
        }
    }

    struct Q(String);
    impl AsyncWorkflowQueue for Q {
        fn id(&self) -> &str {
            &self.0
        }
    }
    struct Provider;
    impl AsyncWorkflowQueueProvider for Provider {
        fn get_predefined_queue(&self, n: &str) -> anyhow::Result<Arc<dyn AsyncWorkflowQueue>> {
            Ok(Arc::new(Q(format!("p:{n}"))))
        }
        fn get_queue(
            &self,
            t: &str,
            _: Option<&DataBlob>,
        ) -> anyhow::Result<Arc<dyn AsyncWorkflowQueue>> {
            Ok(Arc::new(Q(format!("i:{t}"))))
        }
        fn close(&self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[derive(Default)]
    struct Producer {
        sent: Mutex<Vec<ProducerMessage>>,
        fail: bool,
        closed: AtomicUsize,
    }
    impl AsyncMessageProducer for Producer {
        fn publish<'a>(&'a self, m: ProducerMessage) -> ProducerFuture<'a> {
            Box::pin(async move {
                if self.fail {
                    anyhow::bail!("broker down");
                }
                self.sent.lock().unwrap().push(m);
                Ok(())
            })
        }
        fn close(&self) -> anyhow::Result<()> {
            self.closed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct Factory {
        producer: Arc<Producer>,
        created: Mutex<Vec<String>>,
    }
    impl AsyncProducerFactory for Factory {
        fn create(
            &self,
            q: &Arc<dyn AsyncWorkflowQueue>,
        ) -> anyhow::Result<Arc<dyn AsyncMessageProducer>> {
            self.created.lock().unwrap().push(q.id().to_owned());
            Ok(self.producer.clone())
        }
    }

    fn enabled(queue: &str) -> AsyncWorkflowConfiguration {
        AsyncWorkflowConfiguration {
            enabled: true,
            predefined_queue_name: queue.into(),
            ..Default::default()
        }
    }

    fn msg(kind: i32) -> AsyncWorkflowMessage {
        AsyncWorkflowMessage {
            domain: "demo".into(),
            request_id: "request-1".into(),
            partition_key: "wf-1".into(),
            request_type: kind,
            headers: HashMap::from([("k".to_owned(), b"v".to_vec())]),
            encoding: "thriftrw",
            payload: vec![0x59, 0x00],
        }
    }

    fn publisher(
        cfg: AsyncWorkflowConfiguration,
        producer: Arc<Producer>,
    ) -> (QueueAsyncPublisher, Arc<Factory>) {
        let factory = Arc::new(Factory {
            producer,
            created: Mutex::default(),
        });
        (
            QueueAsyncPublisher::new(
                Arc::new(Domains(cfg)),
                Arc::new(Provider),
                factory.clone(),
                ProducerCache::go_defaults(),
            ),
            factory,
        )
    }

    #[tokio::test]
    async fn publishes_exact_envelope_for_both_types() {
        let producer = Arc::new(Producer::default());
        let (p, factory) = publisher(enabled("fast"), producer.clone());
        for kind in [0, 1] {
            assert_eq!(p.publish(msg(kind)).await.unwrap(), serde_json::json!({}));
        }
        let sent = producer.sent.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].request_type, 0);
        assert_eq!(sent[1].request_type, 1);
        assert_eq!(sent[1].partition_key, "wf-1");
        assert_eq!(sent[1].domain_name, "demo");
        assert_eq!(sent[1].request_id, "request-1");
        assert_eq!(sent[1].headers["k"], b"v");
        assert_eq!(sent[1].encoding, "thriftrw");
        assert_eq!(sent[1].payload, [0x59, 0x00]);
        // Producer cached by queue ID: created once.
        assert_eq!(*factory.created.lock().unwrap(), ["p:fast"]);
    }

    #[tokio::test]
    async fn disabled_domain_is_bad_request_without_producer() {
        let producer = Arc::new(Producer::default());
        let (p, factory) = publisher(AsyncWorkflowConfiguration::default(), producer.clone());
        let err = p.publish(msg(0)).await.unwrap_err();
        assert!(matches!(err, CadenceError::BadRequest(ref e)
                if e.to_string() == "async workflow is not enabled for domain demo"));
        assert!(factory.created.lock().unwrap().is_empty());
        assert!(producer.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn publish_failure_passes_through() {
        let producer = Arc::new(Producer {
            fail: true,
            ..Default::default()
        });
        let (p, _) = publisher(enabled("fast"), producer.clone());
        let err = p.publish(msg(0)).await.unwrap_err();
        assert!(matches!(err, CadenceError::Internal(ref e) if e.to_string() == "broker down"));
        assert!(producer.sent.lock().unwrap().is_empty());
    }

    #[test]
    fn cache_evicts_oldest_at_max_and_closes_it() {
        let cache = ProducerCache::new(Duration::from_secs(60), 2);
        let made: Vec<Arc<Producer>> = (0..3).map(|_| Arc::new(Producer::default())).collect();
        for (i, p) in made.iter().enumerate() {
            let p = p.clone();
            cache
                .get_or_create(&format!("q{i}"), move || Ok(p))
                .unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(cache.len(), 2);
        assert_eq!(made[0].closed.load(Ordering::SeqCst), 1);
        assert_eq!(made[2].closed.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn cache_entry_expires_after_ttl() {
        let cache = ProducerCache::new(Duration::from_millis(1), 10);
        let first = Arc::new(Producer::default());
        let f = first.clone();
        cache.get_or_create("q", move || Ok(f)).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let second = Arc::new(Producer::default());
        let s = second.clone();
        cache.get_or_create("q", move || Ok(s)).unwrap();
        assert_eq!(first.closed.load(Ordering::SeqCst), 1);
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test]
    async fn production_publisher_reports_missing_transport() {
        let p = production_publisher(
            Arc::new(Domains(enabled("fast"))),
            HashMap::new(),
            None,
            0,
            Arc::new(cadence_service_core::matching_metrics::NoopMetricSink),
        )
        .unwrap();
        let err = p.publish(msg(0)).await.unwrap_err();
        assert!(matches!(err, CadenceError::Internal(_)));
    }

    #[derive(Default)]
    struct HistoryClient {
        requests: Mutex<Vec<EnqueueAsyncWorkflowMessageRequest>>,
        fail: bool,
    }

    #[tonic::async_trait]
    impl HistoryQueueClient for HistoryClient {
        async fn enqueue(
            &self,
            request: EnqueueAsyncWorkflowMessageRequest,
        ) -> Result<(), CadenceError> {
            self.requests.lock().unwrap().push(request);
            if self.fail {
                return Err(cadence_api::errors::ServiceBusyError::new("shard moved").into());
            }
            Ok(())
        }
    }

    fn history_queues() -> HashMap<String, AsyncWorkflowQueueProviderConfig> {
        serde_yaml::from_str("fast: {type: history, config: {}}").unwrap()
    }

    #[tokio::test]
    async fn history_queue_routes_both_async_apis_and_preserves_the_envelope() {
        let client = Arc::new(HistoryClient::default());
        for (kind, config) in [
            (0, enabled("fast")),
            (
                1,
                AsyncWorkflowConfiguration {
                    enabled: true,
                    queue_type: "history".into(),
                    queue_config: Some(DataBlob {
                        data: b"{}".to_vec(),
                        encoding_type: Some(cadence_api::enums::EncodingType::JSON),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
        ] {
            let p = production_publisher(
                Arc::new(Domains(config)),
                history_queues(),
                Some(client.clone()),
                16,
                Arc::new(RecordingMetricSink::default()),
            )
            .unwrap();
            p.publish(msg(kind)).await.unwrap();
        }
        let requests = client.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (request, request_type) in requests.iter().zip([1, 2]) {
            assert_eq!(
                request.shard_id,
                crate::workflow_matching::workflow_id_to_history_shard("wf-1", 16)
            );
            assert_eq!(request.domain_name, "demo");
            assert_eq!(request.workflow_id, "wf-1");
            assert_eq!(request.request_id, "request-1");
            assert_eq!(request.request_type, request_type);
            let payload = request.payload.as_ref().unwrap();
            assert_eq!(payload.encoding_type, 1);
            assert_eq!(payload.data[0], 0x59);
            let envelope = read_struct(&mut Reader::new(&payload.data[1..])).unwrap();
            let value = |id| {
                envelope
                    .fields
                    .iter()
                    .find(|(key, _)| *key == id)
                    .map(|(_, value)| value)
            };
            assert_eq!(value(10), Some(&Value::Bytes(b"wf-1".to_vec())));
            assert_eq!(value(12), Some(&Value::I32(request_type - 1)));
            assert_eq!(value(16), Some(&Value::Bytes(b"thriftrw".to_vec())));
            assert_eq!(value(18), Some(&Value::Bytes(vec![0x59, 0])));
            assert_eq!(value(20), Some(&Value::Bytes(b"demo".to_vec())));
            assert_eq!(value(22), Some(&Value::Bytes(b"request-1".to_vec())));
            assert_eq!(
                value(14),
                Some(&Value::Struct(Struct {
                    fields: vec![(
                        10,
                        Value::Map(vec![(
                            Value::Bytes(b"k".to_vec()),
                            Value::Bytes(b"v".to_vec())
                        )])
                    )],
                })),
            );
            if let Some(path) = std::env::var_os("FRONTEND_ASYNC_WIRE_EVIDENCE") {
                let path = std::path::PathBuf::from(path);
                std::fs::create_dir_all(&path).unwrap();
                std::fs::write(
                    path.join(format!("history-{request_type}.bin")),
                    &payload.data,
                )
                .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn history_queue_requires_identity_and_propagates_history_errors() {
        let client = Arc::new(HistoryClient {
            fail: true,
            ..Default::default()
        });
        let metrics = Arc::new(RecordingMetricSink::default());
        let p = production_publisher(
            Arc::new(Domains(enabled("fast"))),
            history_queues(),
            Some(client.clone()),
            16,
            metrics.clone(),
        )
        .unwrap();
        let mut missing_domain = msg(0);
        missing_domain.domain.clear();
        let mut missing_request = msg(0);
        missing_request.request_id.clear();
        for (request, message) in [
            (
                missing_domain,
                "Domain is required for async requests on a history-backed queue.",
            ),
            (
                missing_request,
                "RequestID is required for async requests on a history-backed queue.",
            ),
            (
                msg(42),
                "unsupported async request type AsyncRequestType(42)",
            ),
        ] {
            let error = p.publish(request).await.unwrap_err();
            assert!(
                matches!(error, CadenceError::BadRequest(ref error) if error.to_string() == message)
            );
        }
        assert!(client.requests.lock().unwrap().is_empty());
        let error = p.publish(msg(0)).await.unwrap_err();
        assert!(
            matches!(error, CadenceError::ServiceBusy(ref error) if error.to_string() == "shard moved")
        );
        assert_eq!(client.requests.lock().unwrap().len(), 1);
        let events = metrics.events();
        assert!(events.iter().all(|event| event.tags["topic"] == "history"));
        assert_eq!(
            events
                .iter()
                .filter(|event| event.name == "cadence_client_errors")
                .count(),
            4
        );
    }

    #[test]
    fn history_producer_requires_client_and_positive_shard_count() {
        let metrics = Arc::new(RecordingMetricSink::default());
        assert!(HistoryProducer::new(None, 16, metrics.clone()).is_err());
        let client = Arc::new(HistoryClient::default());
        assert!(HistoryProducer::new(Some(client.clone()), 0, metrics.clone()).is_err());
        assert!(HistoryProducer::new(Some(client), 16, metrics).is_ok());
    }
}
