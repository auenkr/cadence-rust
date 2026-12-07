//! Port of Go `service/worker/indexer` (`indexer.go`, `migration_indexer.go`):
//! Kafka visibility messages -> ElasticSearch/OpenSearch bulk writes.

pub mod bulk;
pub mod es_processor;
pub mod es_response;
pub mod fields;
pub mod message;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use cadence_service_core::config::{ElasticSearchConfig, KafkaConfig};

use crate::messaging::kafka::KafkaConsumer;
use crate::messaging::Message;
use bulk::{BulkParams, BulkRequest, EsEndpoint, RequestType};
use es_processor::EsProcessor;
use message::{decode, generate_doc_id, generate_es_doc, ES_DOC_ID_SIZE_LIMIT};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    ElasticSearch,
    DualMigration,
}

/// Go `constants.VisibilityAppName`.
pub const VISIBILITY_APP_NAME: &str = "visibility";
const VERSION_TYPE_EXTERNAL: &str = "external";
/// Go `es.GetESDocType`.
const ES_DOC_TYPE: &str = "_doc";

/// Dynamic values read for every message (Go `Config.EnableQueryAttributeValidation`,
/// `Config.ValidSearchAttributes`).
pub type AttrValidation = Arc<dyn Fn() -> (bool, BTreeSet<String>) + Send + Sync>;

/// Go indexer `Config`.
#[derive(Clone)]
pub struct IndexerConfig {
    pub indexer_concurrency: usize,
    pub es_processor_num_of_workers: usize,
    pub es_processor_bulk_actions: i64,
    pub es_processor_bulk_size: i64,
    pub es_processor_flush_interval: Duration,
    pub validation: AttrValidation,
    /// Go `metricsClient`.
    pub metrics: crate::metrics::Sink,
}

/// Go `metrics.IndexProcessorScope` / `metrics.ESProcessorScope`.
pub const INDEX_PROCESSOR_SCOPE: &str = "IndexProcessor";
pub const ES_PROCESSOR_SCOPE: &str = "ESProcessor";
pub const INDEX_PROCESSOR_CORRUPTED_DATA: &str = "index_processor_corrupted_data";
pub const INDEX_PROCESSOR_PROCESS_MSG_LATENCY: &str = "index_processor_process_msg_latency";
pub const INDEX_PROCESSOR_PROCESS_MSG_LATENCY_HISTOGRAM: &str =
    "index_processor_process_msg_latency_ns";
pub const ES_PROCESSOR_REQUESTS: &str = "es_processor_requests";
pub const ES_PROCESSOR_RETRIES: &str = "es_processor_retries";
pub const ES_PROCESSOR_FAILURES: &str = "es_processor_errors";
pub const ES_PROCESSOR_CORRUPTED_DATA: &str = "es_processor_corrupted_data";
pub const ES_PROCESSOR_PROCESS_MSG_LATENCY: &str = "es_processor_process_msg_latency";
pub const ES_PROCESSOR_PROCESS_MSG_LATENCY_HISTOGRAM: &str = "es_processor_process_msg_latency_ns";

impl IndexerConfig {
    /// Go dynamic-config defaults.
    pub fn with_defaults(validation: AttrValidation) -> Self {
        Self {
            indexer_concurrency: 1000,
            es_processor_num_of_workers: 1,
            es_processor_bulk_actions: 1000,
            es_processor_bulk_size: 2 << 24,
            es_processor_flush_interval: Duration::from_secs(1),
            validation,
            metrics: crate::metrics::noop(),
        }
    }
}

/// Go `getConsumerName`.
pub fn consumer_name(topic: &str) -> String {
    format!("{topic}-consumer")
}

/// Go `Indexer`.
pub struct Indexer {
    config: IndexerConfig,
    es_index_name: String,
    consumer: Arc<KafkaConsumer>,
    processor: Arc<EsProcessor>,
    workers: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Indexer {
    /// Go `NewIndexer`; `consumer_name_override` is `ESConfig.ConsumerName`.
    pub fn new(
        config: IndexerConfig,
        kafka: &KafkaConfig,
        es: &ElasticSearchConfig,
        visibility_name: &str,
        consumer_name_override: &str,
        processor_name: &str,
    ) -> Result<Self, String> {
        let name = if consumer_name_override.is_empty() {
            consumer_name(visibility_name)
        } else {
            consumer_name_override.to_string()
        };
        let consumer = KafkaConsumer::new(kafka, VISIBILITY_APP_NAME, &name)?;
        let processor = EsProcessor::start(
            EsEndpoint::from_config(es)?,
            BulkParams {
                name: processor_name.into(),
                num_workers: config.es_processor_num_of_workers,
                bulk_actions: config.es_processor_bulk_actions,
                bulk_size: config.es_processor_bulk_size,
                flush_interval: config.es_processor_flush_interval,
            },
            config.metrics.clone(),
        );
        Ok(Self {
            config,
            es_index_name: visibility_name.to_string(),
            consumer: Arc::new(consumer),
            processor: Arc::new(processor),
            workers: Default::default(),
        })
    }

    /// Go `Start`: start the consumer and `IndexerConcurrency` message loops.
    pub fn start(&self) -> Result<(), String> {
        self.consumer.start()?;
        let mut workers = self.workers.lock().unwrap_or_else(|e| e.into_inner());
        for _ in 0..self.config.indexer_concurrency.max(1) {
            let rx = self.consumer.messages();
            let processor = self.processor.clone();
            let index = self.es_index_name.clone();
            let validation = self.config.validation.clone();
            let metrics = self.config.metrics.clone();
            workers.push(tokio::spawn(async move {
                loop {
                    let msg = { rx.lock().await.recv().await };
                    let Some(msg) = msg else { return };
                    // Go messageProcessLoop: timer + exponential histogram around process.
                    let start = std::time::Instant::now();
                    let res = process(&processor, &index, &validation, &metrics, &msg).await;
                    crate::metrics::record_timer_and_histogram(
                        metrics.as_ref(),
                        INDEX_PROCESSOR_SCOPE,
                        INDEX_PROCESSOR_PROCESS_MSG_LATENCY,
                        INDEX_PROCESSOR_PROCESS_MSG_LATENCY_HISTOGRAM,
                        start.elapsed(),
                    );
                    if let Err(e) = res {
                        eprintln!(
                            "indexer process error partition={} offset={}: {e}",
                            msg.partition, msg.offset
                        );
                        let _ = msg.nack().await;
                    }
                }
            }));
        }
        eprintln!("indexer started for index {}", self.es_index_name);
        Ok(())
    }

    /// Go `Stop`.
    pub async fn stop(&self) {
        self.consumer.stop().await;
        self.processor.stop().await;
        let workers: Vec<_> =
            std::mem::take(&mut *self.workers.lock().unwrap_or_else(|e| e.into_inner()));
        let all = futures_join(workers);
        if tokio::time::timeout(Duration::from_secs(10), all)
            .await
            .is_err()
        {
            eprintln!("Index bulkProcessor timed out on worker shutdown.");
        }
    }
}

async fn futures_join(handles: Vec<tokio::task::JoinHandle<()>>) {
    for h in handles {
        let _ = h.await;
    }
}

/// Go `process` + `addMessageToES`.
async fn process(
    processor: &EsProcessor,
    index: &str,
    validation: &AttrValidation,
    metrics: &crate::metrics::Sink,
    kafka_msg: &Message,
) -> Result<(), String> {
    let corrupted = || {
        crate::metrics::inc_counter(
            metrics.as_ref(),
            INDEX_PROCESSOR_SCOPE,
            INDEX_PROCESSOR_CORRUPTED_DATA,
            &[],
        )
    };
    let msg = decode(&kafka_msg.value).map_err(|e| {
        corrupted();
        format!("Failed to deserialize index messages. {e}")
    })?;
    let doc_id = generate_doc_id(msg.workflow_id(), msg.run_id());
    if doc_id.len() >= ES_DOC_ID_SIZE_LIMIT {
        eprintln!(
            "Index message is too long domain={} wid={} rid={}",
            msg.domain_id(),
            msg.workflow_id(),
            msg.run_id()
        );
        let _ = kafka_msg.nack().await;
        return Ok(());
    }
    let offset_key = format!("{}-{}", kafka_msg.partition, kafka_msg.offset);
    let (request_type, key, doc) = match msg.message_type() {
        message::MESSAGE_TYPE_INDEX | message::MESSAGE_TYPE_CREATE => {
            let (enabled, attrs) = validation();
            let doc = generate_es_doc(&msg, &offset_key, enabled, &attrs, &corrupted)?;
            let t = if msg.message_type() == message::MESSAGE_TYPE_INDEX {
                RequestType::Index
            } else {
                RequestType::Create
            };
            (t, offset_key, Some(doc))
        }
        message::MESSAGE_TYPE_DELETE => (RequestType::Delete, doc_id.clone(), None),
        _ => {
            eprintln!("Unknown message type");
            corrupted();
            return Err("unknown message type".into());
        }
    };
    let request = BulkRequest {
        request_type,
        index: index.to_string(),
        doc_type: ES_DOC_TYPE.into(),
        id: doc_id,
        version: msg.version(),
        version_type: VERSION_TYPE_EXTERNAL.into(),
        doc,
        key: key.clone(),
    };
    processor.add(request, key, kafka_msg.clone()).await;
    Ok(())
}

/// Go `DualIndexer` (`NewMigrationDualIndexer`): two independent indexers.
pub struct DualIndexer {
    pub primary: Indexer,
    pub secondary: Indexer,
}

impl DualIndexer {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        config: IndexerConfig,
        kafka: &KafkaConfig,
        primary_es: &ElasticSearchConfig,
        secondary_es: &ElasticSearchConfig,
        primary_visibility_name: &str,
        secondary_visibility_name: &str,
        primary_consumer_name: &str,
        secondary_consumer_name: &str,
    ) -> Result<Self, String> {
        let primary = Indexer::new(
            config.clone(),
            kafka,
            primary_es,
            primary_visibility_name,
            primary_consumer_name,
            "visibility-processor",
        )?;
        // Go defaults the secondary consumer name from the primary visibility name.
        let secondary_name = if secondary_consumer_name.is_empty() {
            consumer_name(primary_visibility_name)
        } else {
            secondary_consumer_name.to_string()
        };
        let secondary = match Indexer::new(
            config,
            kafka,
            secondary_es,
            secondary_visibility_name,
            &secondary_name,
            "migration-visibility-processor",
        ) {
            Ok(secondary) => secondary,
            Err(e) => {
                primary.stop().await;
                return Err(e);
            }
        };
        Ok(Self { primary, secondary })
    }

    pub fn start(&self) -> Result<(), String> {
        self.primary.start()?;
        self.secondary.start()
    }

    pub async fn stop(&self) {
        self.primary.stop().await;
        self.secondary.stop().await;
    }
}
