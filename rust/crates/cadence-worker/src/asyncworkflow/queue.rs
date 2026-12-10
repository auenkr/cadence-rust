//! Port of Go `common/asyncworkflow/queue/{provider.go,provider/provider.go}`
//! and the Kafka and History queue providers (consumer side).

use std::collections::HashMap;

use cadence_api::enums::EncodingType;
use cadence_api::types::DataBlob;
use cadence_service_core::config::{
    validate_history_async_queue_blob, validate_history_async_queue_yaml,
    AsyncWorkflowQueueProviderConfig, KafkaSasl, KafkaTls, HISTORY_ASYNC_QUEUE_TYPE,
};
use serde::Deserialize;

#[cfg(feature = "kafka")]
use crate::messaging::kafka::AppTopics;
use crate::messaging::kafka::KafkaConsumer;
#[cfg(not(feature = "kafka"))]
use crate::messaging::kafka::KAFKA_UNAVAILABLE;

/// Go kafka `init.go` registered queue type.
pub const KAFKA_QUEUE_TYPE: &str = "kafka";

/// Go kafka `queueConfig`.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct QueueConfig {
    pub connection: ConnectionConfig,
    pub topic: String,
}

/// Go kafka `connectionConfig`.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ConnectionConfig {
    pub brokers: Vec<String>,
    pub tls: KafkaTls,
    pub sasl: KafkaSasl,
}

impl QueueConfig {
    /// Go `queueConfig.ID()`.
    pub fn id(&self) -> String {
        format!(
            "kafka::{}/{}",
            self.topic,
            self.connection.brokers.join(",")
        )
    }
}

/// Go `provider.Queue` for kafka (`queueImpl`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Queue {
    Kafka(Box<QueueConfig>),
    History,
}

impl Queue {
    /// Go `newQueue`: brokers are sorted.
    fn new(mut config: QueueConfig) -> Self {
        config.connection.brokers.sort();
        Self::Kafka(Box::new(config))
    }

    pub fn id(&self) -> String {
        match self {
            Self::Kafka(config) => config.id(),
            Self::History => HISTORY_ASYNC_QUEUE_TYPE.to_owned(),
        }
    }

    /// Go `queueImpl.CreateConsumer`: consumer group `<topic>-asyncwf-consumer`,
    /// DLQ `<topic>-dlq` on the same brokers.
    #[cfg(feature = "kafka")]
    pub fn create_consumer(&self) -> Result<Option<KafkaConsumer>, String> {
        let Self::Kafka(c) = self else {
            eprintln!(
                "History-backed async workflow queues are consumed inside the history service"
            );
            return Ok(None);
        };
        validate_sasl(&c.connection.sasl)
            .map_err(|e| format!("failed to create kafka sarama config: {e}"))?;
        let topics = AppTopics {
            topic: c.topic.clone(),
            brokers: c.connection.brokers.clone(),
            dlq_topic: format!("{}-dlq", c.topic),
            dlq_brokers: c.connection.brokers.clone(),
        };
        let group = format!("{}-asyncwf-consumer", c.topic);
        // The Go async queue disables Sarama auto-commit. Its consumer marks
        // completed offsets in memory without sending a broker commit.
        KafkaConsumer::with_offset_commit(
            topics,
            &group,
            &c.connection.tls,
            &c.connection.sasl,
            false,
        )
        .map(Some)
        .map_err(|e| format!("failed to create kafka consumer: {e}"))
    }
    #[cfg(not(feature = "kafka"))]
    pub fn create_consumer(&self) -> Result<Option<KafkaConsumer>, String> {
        match self {
            Self::History => Ok(None),
            Self::Kafka(_) => Err(KAFKA_UNAVAILABLE.into()),
        }
    }
}

/// Go `newSaramaConfigWithAuth` SASL algorithm check.
#[cfg(feature = "kafka")]
fn validate_sasl(sasl: &KafkaSasl) -> Result<(), String> {
    if sasl.enabled && !matches!(sasl.algorithm.as_str(), "sha512" | "sha256" | "plain") {
        return Err(format!("unknown SASL algorithm {}", sasl.algorithm));
    }
    Ok(())
}

/// Go json.Unmarshal into structs without json tags matches keys
/// case-insensitively. Rewrites keys to the serde names.
fn canonical_keys(v: serde_json::Value) -> serde_json::Value {
    const NAMES: &[&str] = &[
        "connection",
        "topic",
        "brokers",
        "tls",
        "sasl",
        "enabled",
        "certFile",
        "keyFile",
        "caFile",
        "caFiles",
        "enableHostVerification",
        "requireClientAuth",
        "serverName",
        "user",
        "password",
        "algorithm",
    ];
    match v {
        serde_json::Value::Object(m) => serde_json::Value::Object(
            m.into_iter()
                .map(|(k, v)| {
                    let key = NAMES
                        .iter()
                        .find(|n| n.eq_ignore_ascii_case(&k))
                        .map_or(k, |n| (*n).to_owned());
                    (key, canonical_keys(v))
                })
                .collect(),
        ),
        serde_json::Value::Array(a) => {
            serde_json::Value::Array(a.into_iter().map(canonical_keys).collect())
        }
        other => other,
    }
}

/// Go kafka `decoderImpl.Decode` (JSON blobs only).
fn decode_blob(blob: Option<&DataBlob>) -> Result<QueueConfig, String> {
    let encoding = blob
        .and_then(|b| b.encoding_type)
        .unwrap_or(EncodingType::ThriftRW);
    if encoding != EncodingType::JSON {
        return Err(format!(
            "bad config: unsupported encoding type {}",
            encoding.as_str()
        ));
    }
    let data = blob.map(|b| b.data.as_slice()).unwrap_or_default();
    let value: serde_json::Value =
        serde_json::from_slice(data).map_err(|e| format!("bad config: {e}"))?;
    serde_json::from_value(canonical_keys(value)).map_err(|e| format!("bad config: {e}"))
}

/// Go `providerImpl`.
#[derive(Debug, Default)]
pub struct Provider {
    queues: HashMap<String, Queue>,
}

impl Provider {
    /// Go `NewAsyncQueueProvider`.
    pub fn new(cfg: &HashMap<String, AsyncWorkflowQueueProviderConfig>) -> Result<Self, String> {
        let mut queues = HashMap::new();
        for (name, q) in cfg {
            if q.queue_type == HISTORY_ASYNC_QUEUE_TYPE {
                validate_history_async_queue_yaml(q.config.as_ref())?;
                queues.insert(name.clone(), Queue::History);
                continue;
            }
            if q.queue_type != KAFKA_QUEUE_TYPE {
                return Err(format!("queue type {} not registered", q.queue_type));
            }
            let config: QueueConfig = match &q.config {
                Some(v) => {
                    serde_yaml::from_value(v.clone()).map_err(|e| format!("bad config: {e}"))?
                }
                None => QueueConfig::default(),
            };
            queues.insert(name.clone(), Queue::new(config));
        }
        Ok(Self { queues })
    }

    /// Go `GetPredefinedQueue`.
    pub fn get_predefined_queue(&self, name: &str) -> Result<Queue, String> {
        self.queues
            .get(name)
            .cloned()
            .ok_or_else(|| format!("queue {name} not found"))
    }

    /// Go `GetQueue`.
    pub fn get_queue(&self, queue_type: &str, config: Option<&DataBlob>) -> Result<Queue, String> {
        if queue_type == HISTORY_ASYNC_QUEUE_TYPE {
            validate_history_async_queue_blob(config)?;
            return Ok(Queue::History);
        }
        if queue_type != KAFKA_QUEUE_TYPE {
            return Err(format!("queue type {queue_type} not registered"));
        }
        Ok(Queue::new(decode_blob(config)?))
    }

    /// Go `ConsumerManager.getQueue`.
    pub fn queue_for(
        &self,
        cfg: &cadence_api::types::AsyncWorkflowConfiguration,
    ) -> Result<Queue, String> {
        if !cfg.predefined_queue_name.is_empty() {
            return self.get_predefined_queue(&cfg.predefined_queue_name);
        }
        self.get_queue(&cfg.queue_type, cfg.queue_config.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn predefined_queue_sorts_brokers_and_builds_go_id() {
        let cfg: HashMap<String, AsyncWorkflowQueueProviderConfig> = serde_yaml::from_str(
            "q1:\n  type: kafka\n  config:\n    connection:\n      brokers: [b:9092, a:9092]\n    topic: wf\n",
        )
        .unwrap();
        let p = Provider::new(&cfg).unwrap();
        assert_eq!(
            p.get_predefined_queue("q1").unwrap().id(),
            "kafka::wf/a:9092,b:9092"
        );
        assert_eq!(
            p.get_predefined_queue("nope").unwrap_err(),
            "queue nope not found"
        );
    }

    #[test]
    fn unknown_type_fails_provider() {
        let cfg: HashMap<String, AsyncWorkflowQueueProviderConfig> =
            serde_yaml::from_str("q1:\n  type: sqs\n").unwrap();
        assert_eq!(
            Provider::new(&cfg).unwrap_err(),
            "queue type sqs not registered"
        );
    }

    #[test]
    fn history_queue_is_registered_with_no_worker_consumer() {
        let cfg = serde_yaml::from_str("q1: {type: history, config: {}}").unwrap();
        let provider = Provider::new(&cfg).unwrap();
        let history = provider.get_predefined_queue("q1").unwrap();
        assert_eq!(history.id(), "history");
        assert!(history.create_consumer().unwrap().is_none());

        for (encoding_type, data, valid) in [
            (EncodingType::JSON, &b"{}"[..], true),
            (EncodingType::JSON, &b"{"[..], false),
            (EncodingType::ThriftRW, &b"{}"[..], false),
        ] {
            let blob = DataBlob {
                encoding_type: Some(encoding_type),
                data: data.to_vec(),
                ..Default::default()
            };
            assert_eq!(provider.get_queue("history", Some(&blob)).is_ok(), valid);
        }
        let invalid = serde_yaml::from_str("q1: {type: history, config: []}").unwrap();
        assert!(Provider::new(&invalid).is_err());
    }

    #[test]
    fn inline_json_blob_matches_keys_case_insensitively() {
        let p = Provider::default();
        let blob = DataBlob {
            checksum: Vec::new(),
            encoding_type: Some(EncodingType::JSON),
            data: br#"{"Connection":{"Brokers":["k2","k1"],"SASL":{"Enabled":false}},"Topic":"t"}"#
                .to_vec(),
        };
        assert_eq!(
            p.get_queue("kafka", Some(&blob)).unwrap().id(),
            "kafka::t/k1,k2"
        );
        let thrift = DataBlob {
            checksum: Vec::new(),
            encoding_type: Some(EncodingType::ThriftRW),
            data: vec![],
        };
        assert_eq!(
            p.get_queue("kafka", Some(&thrift)).unwrap_err(),
            "bad config: unsupported encoding type ThriftRW"
        );
        assert_eq!(
            p.get_queue("x", None).unwrap_err(),
            "queue type x not registered"
        );
    }

    #[test]
    fn unknown_sasl_algorithm_fails_consumer_creation() {
        let mut config = QueueConfig::default();
        config.connection.sasl.enabled = true;
        config.connection.sasl.algorithm = "md5".into();
        assert!(Queue::new(config)
            .create_consumer()
            .err()
            .unwrap()
            .contains("unknown SASL algorithm md5"));
    }
}
