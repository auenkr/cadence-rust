//! Port of Go `common/messaging/kafka/{client_impl,consumer_impl}.go`.
//!
//! Go uses a Sarama consumer group; this uses librdkafka's consumer group with the
//! same group id, `range` assignment, oldest initial offset and a one-second
//! offset commit interval for applications that enable auto-commit. Offsets are
//! stored only through the per-partition
//! continuous ack manager (`ackLevel + 1`, Go `MarkOffset`), so committed
//! progress matches Go. Nacked messages are published to the application's DLQ
//! topic with the Go DLQ retry policy before they are completed.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cadence_service_core::config::{KafkaConfig, KafkaSasl, KafkaTls};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientContext, Message as _, Offset, TopicPartitionList};
use tokio::sync::mpsc;

use super::ack_manager::PartitionAckManager;
use super::{BoxFuture, Completer, Message};

/// Go `rcvBufferSize`.
pub const RCV_BUFFER_SIZE: usize = 2 * 1024;
/// Go `dlqPublishTimeout`.
const DLQ_PUBLISH_TIMEOUT: Duration = Duration::from_secs(60);

/// Resolved topic/broker information for one Kafka application (Go `GetTopicsForApplication`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppTopics {
    pub topic: String,
    pub brokers: Vec<String>,
    pub dlq_topic: String,
    pub dlq_brokers: Vec<String>,
}

fn brokers_for_topic(cfg: &KafkaConfig, topic: &str) -> Result<Vec<String>, String> {
    let topic_cfg = cfg
        .topics
        .get(topic)
        .ok_or_else(|| format!("Missing Topic Config for Topic {topic}"))?;
    let cluster = cfg.clusters.get(&topic_cfg.cluster).ok_or_else(|| {
        format!(
            "Missing Kafka Cluster Config for Cluster {}",
            topic_cfg.cluster
        )
    })?;
    if cluster.brokers.is_empty() {
        return Err(format!(
            "Missing Kafka Brokers Config for Cluster {}",
            topic_cfg.cluster
        ));
    }
    Ok(cluster
        .brokers
        .iter()
        .map(|b| {
            if b.contains(':') {
                b.clone()
            } else {
                format!("{b}:9092")
            }
        })
        .collect())
}

pub fn app_topics(cfg: &KafkaConfig, app: &str) -> Result<AppTopics, String> {
    let topics = cfg
        .applications
        .get(app)
        .ok_or_else(|| format!("Missing Topics Config for application {app}"))?;
    Ok(AppTopics {
        topic: topics.topic.clone(),
        brokers: brokers_for_topic(cfg, &topics.topic)?,
        dlq_topic: topics.dlq_topic.clone(),
        dlq_brokers: brokers_for_topic(cfg, &topics.dlq_topic)?,
    })
}

/// Go `initAuth` + `Net.TLS` mapped to librdkafka settings.
pub fn apply_auth(cc: &mut ClientConfig, tls: &KafkaTls, sasl: &KafkaSasl) -> Result<(), String> {
    let protocol = match (tls.enabled, sasl.enabled) {
        (false, false) => "plaintext",
        (true, false) => "ssl",
        (false, true) => "sasl_plaintext",
        (true, true) => "sasl_ssl",
    };
    cc.set("security.protocol", protocol);
    if tls.enabled {
        if !tls.server_name.is_empty() {
            cc.set("ssl.server.name", &tls.server_name);
        }
        let mut ca_pem = String::new();
        for file in tls
            .ca_files
            .iter()
            .chain(std::iter::once(&tls.ca_file).filter(|file| !file.is_empty()))
        {
            ca_pem.push_str(
                &std::fs::read_to_string(file)
                    .map_err(|error| format!("reading Kafka CA file {file}: {error}"))?,
            );
            ca_pem.push('\n');
        }
        if !ca_pem.is_empty() {
            cc.set("ssl.ca.pem", ca_pem);
        }
        if !tls.cert_file.is_empty() && !tls.key_file.is_empty() {
            cc.set("ssl.certificate.location", &tls.cert_file);
            cc.set("ssl.key.location", &tls.key_file);
        }
        // Go: InsecureSkipVerify = !EnableHostVerification.
        if tls.enable_host_verification {
            cc.set("ssl.endpoint.identification.algorithm", "https");
            cc.set("enable.ssl.certificate.verification", "true");
        } else {
            cc.set("ssl.endpoint.identification.algorithm", "none");
            cc.set("enable.ssl.certificate.verification", "false");
        }
    }
    if sasl.enabled {
        let mech = match sasl.algorithm.as_str() {
            "sha512" => "SCRAM-SHA-512",
            "sha256" => "SCRAM-SHA-256",
            "plain" => "PLAIN",
            other => {
                return Err(format!(
                    "invalid SHA algorithm {other}: can be either sha256 or sha512"
                ));
            }
        };
        cc.set("sasl.mechanism", mech);
        cc.set("sasl.username", &sasl.user);
        cc.set("sasl.password", &sasl.password);
    }
    Ok(())
}

/// Shared consumer-group session state (Go `consumerHandlerImpl`).
struct Session {
    generation: AtomicI64,
    manager: Mutex<PartitionAckManager>,
}

struct GroupContext {
    session: Arc<Session>,
}

impl ClientContext for GroupContext {}

impl ConsumerContext for GroupContext {
    /// Go `Setup`: a new session gets a fresh partition ack manager.
    fn post_rebalance(&self, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(_) = rebalance {
            let mut m = self
                .session
                .manager
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *m = PartitionAckManager::default();
            let g = self.session.generation.fetch_add(1, Ordering::SeqCst) + 1;
            eprintln!("start consumer group session generation={g}");
        }
    }
}

struct KafkaCompleter {
    topic: String,
    consumer: Arc<StreamConsumer<GroupContext>>,
    session: Arc<Session>,
    dlq: Option<(FutureProducer, String)>,
}

impl KafkaCompleter {
    /// Go `throttleRetry` with `CreateDlqPublishRetryPolicy` (50ms .. 10s, 10 attempts).
    async fn publish_dlq(&self, msg: &Message) -> Result<(), String> {
        let Some((producer, topic)) = &self.dlq else {
            return Err("no DLQ producer".into());
        };
        let mut interval = Duration::from_millis(50);
        let mut last = String::new();
        for attempt in 0..10 {
            let mut record: FutureRecord<'_, [u8], [u8]> =
                FutureRecord::to(topic).payload(&msg.value[..]);
            if let Some(k) = &msg.key {
                record = record.key(&k[..]);
            }
            match producer.send(record, DLQ_PUBLISH_TIMEOUT).await {
                Ok(_) => return Ok(()),
                Err((e, _)) => last = e.to_string(),
            }
            if attempt < 9 {
                let jitter = 0.8 + rand::random::<f64>() * 0.2;
                tokio::time::sleep(interval.mul_f64(jitter)).await;
                interval = (interval * 2).min(Duration::from_secs(10));
            }
        }
        Err(last)
    }
}

impl Completer for KafkaCompleter {
    fn complete<'a>(&'a self, msg: &'a Message, ack: bool) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let current = self.session.generation.load(Ordering::SeqCst);
            if msg.generation != current {
                eprintln!(
                    "Skip message that is from a previous session partition={} offset={} generation={} current={current}",
                    msg.partition, msg.offset, msg.generation
                );
                return Ok(());
            }
            if !ack {
                match self.publish_dlq(msg).await {
                    Ok(()) => eprintln!("nack message and publish to DLQ partition={} offset={}", msg.partition, msg.offset),
                    Err(_) => eprintln!(
                        "Fail to publish message to DLQ when nacking message, please take action!! partition={} offset={}",
                        msg.partition, msg.offset
                    ),
                }
            }
            let ack_level = {
                let mut m = self
                    .session
                    .manager
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                m.complete_message(msg.partition, msg.offset)
            };
            let ack_level = ack_level.map_err(|e| {
                eprintln!("{e} partition={} offset={}", msg.partition, msg.offset);
                e
            })?;
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(&self.topic, msg.partition, Offset::Offset(ack_level + 1))
                .map_err(|e| e.to_string())?;
            // Partitions revoked since the message was read reject the store; Go's
            // MarkOffset on a stale session is a no-op as well.
            let _ = self.consumer.store_offsets(&tpl);
            Ok(())
        })
    }
}

/// Go `consumerImpl`.
pub struct KafkaConsumer {
    topic: String,
    consumer: Arc<StreamConsumer<GroupContext>>,
    completer: Arc<KafkaCompleter>,
    session: Arc<Session>,
    rx: Arc<tokio::sync::Mutex<mpsc::Receiver<Message>>>,
    tx: Mutex<Option<mpsc::Sender<Message>>>,
    stop: tokio::sync::watch::Sender<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl KafkaConsumer {
    /// Go `clientImpl.NewConsumer(app, consumerName)`.
    pub fn new(cfg: &KafkaConfig, app: &str, consumer_name: &str) -> Result<Self, String> {
        let topics = app_topics(cfg, app)?;
        Self::with_topics(topics, consumer_name, &cfg.tls, &cfg.sasl)
    }

    /// Go `kafka.NewKafkaConsumer(dlqProducer, brokers, topic, group, ...)`
    /// with explicit topic, brokers and DLQ.
    pub fn with_topics(
        topics: AppTopics,
        consumer_name: &str,
        tls: &KafkaTls,
        sasl: &KafkaSasl,
    ) -> Result<Self, String> {
        Self::with_offset_commit(topics, consumer_name, tls, sasl, true)
    }

    pub(crate) fn with_offset_commit(
        topics: AppTopics,
        consumer_name: &str,
        tls: &KafkaTls,
        sasl: &KafkaSasl,
        auto_commit: bool,
    ) -> Result<Self, String> {
        let session = Arc::new(Session {
            generation: AtomicI64::new(0),
            manager: Mutex::new(PartitionAckManager::default()),
        });
        let mut cc = ClientConfig::new();
        cc.set("bootstrap.servers", topics.brokers.join(","))
            .set("group.id", consumer_name)
            .set("enable.auto.commit", auto_commit.to_string())
            .set("auto.commit.interval.ms", "1000")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set("partition.assignment.strategy", "range")
            .set("fetch.max.bytes", (30 * 1024 * 1024).to_string());
        apply_auth(&mut cc, tls, sasl)?;
        let consumer: StreamConsumer<GroupContext> = cc
            .create_with_context(GroupContext {
                session: session.clone(),
            })
            .map_err(|e| e.to_string())?;
        let consumer = Arc::new(consumer);

        let mut pc = ClientConfig::new();
        pc.set("bootstrap.servers", topics.dlq_brokers.join(","));
        apply_auth(&mut pc, tls, sasl)?;
        let producer: FutureProducer = pc.create().map_err(|e| e.to_string())?;

        let (tx, rx) = mpsc::channel(RCV_BUFFER_SIZE);
        let (stop, _) = tokio::sync::watch::channel(false);
        Ok(Self {
            completer: Arc::new(KafkaCompleter {
                topic: topics.topic.clone(),
                consumer: consumer.clone(),
                session: session.clone(),
                dlq: Some((producer, topics.dlq_topic)),
            }),
            topic: topics.topic,
            consumer,
            session,
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
            tx: Mutex::new(Some(tx)),
            stop,
            task: Mutex::new(None),
        })
    }

    /// Go `Start`: subscribe and pump claimed messages into the channel.
    pub fn start(&self) -> Result<(), String> {
        self.consumer
            .subscribe(&[&self.topic])
            .map_err(|e| e.to_string())?;
        let tx = self
            .tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or("consumer already started")?;
        let consumer = self.consumer.clone();
        let session = self.session.clone();
        let completer: Arc<dyn Completer> = self.completer.clone();
        let mut stop = self.stop.subscribe();
        let handle = tokio::spawn(async move {
            loop {
                let received = tokio::select! {
                    _ = stop.changed() => break,
                    m = consumer.recv() => m,
                };
                let m = match received {
                    Ok(m) => m,
                    Err(e) => {
                        eprintln!("Error from consumer: {e}");
                        continue;
                    }
                };
                let generation = session.generation.load(Ordering::SeqCst);
                let (partition, offset) = (m.partition(), m.offset());
                session
                    .manager
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .add_message(partition, offset);
                let msg = Message {
                    key: m.key().map(<[u8]>::to_vec),
                    value: m.payload().map(<[u8]>::to_vec).unwrap_or_default(),
                    partition,
                    offset,
                    generation,
                    completer: completer.clone(),
                };
                drop(m);
                tokio::select! {
                    _ = stop.changed() => break,
                    r = tx.send(msg) => if r.is_err() { break },
                }
            }
            eprintln!("context was cancel, stopping consumer loop");
            // Dropping tx closes the channel (Go `consumerHandler.stop`).
        });
        *self.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
        Ok(())
    }

    /// Shared receiver; several workers may pull from it (Go `Messages()`).
    pub fn messages(&self) -> Arc<tokio::sync::Mutex<mpsc::Receiver<Message>>> {
        self.rx.clone()
    }

    /// Go `Stop`.
    pub async fn stop(&self) {
        eprintln!("Stopping consumer");
        let _ = self.stop.send(true);
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(t) = task {
            let _ = t.await;
        }
        self.consumer.unsubscribe();
        eprintln!("Stopped consumer");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_service_core::config::{KafkaClusterConfig, KafkaTopicConfig, KafkaTopicList};

    #[test]
    fn kafka_tls_loads_every_configured_ca_and_only_accepts_a_client_key_pair() {
        let dir = std::env::temp_dir().join(format!("worker-kafka-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let first = dir.join("first.pem");
        let second = dir.join("second.pem");
        std::fs::write(&first, "first CA").unwrap();
        std::fs::write(&second, "second CA").unwrap();
        let tls = KafkaTls {
            enabled: true,
            ca_files: vec![first.to_string_lossy().into_owned()],
            ca_file: second.to_string_lossy().into_owned(),
            cert_file: "single certificate".into(),
            ..Default::default()
        };
        let mut config = ClientConfig::new();
        let result = apply_auth(&mut config, &tls, &KafkaSasl::default());
        std::fs::remove_dir_all(dir).unwrap();
        result.unwrap();
        assert_eq!(config.get("ssl.ca.pem"), Some("first CA\nsecond CA\n"));
        assert_eq!(config.get("ssl.certificate.location"), None);
    }

    #[test]
    fn kafka_tls_override_preserves_certificate_verification() {
        let mut config = ClientConfig::new();
        let tls = KafkaTls {
            enabled: true,
            enable_host_verification: true,
            server_name: "kafka.example.com".into(),
            ..Default::default()
        };
        config.set("bootstrap.servers", "127.0.0.1:9092");
        apply_auth(&mut config, &tls, &KafkaSasl::default()).unwrap();
        let native = config.create_native_config().unwrap();
        assert_eq!(native.get("ssl.server.name").unwrap(), "kafka.example.com");
        assert_eq!(native.get("bootstrap.servers").unwrap(), "127.0.0.1:9092");
        assert_eq!(
            native.get("ssl.endpoint.identification.algorithm").unwrap(),
            "https"
        );
        assert_eq!(
            native.get("enable.ssl.certificate.verification").unwrap(),
            "true"
        );
    }

    #[test]
    fn kafka_sasl_requires_an_explicit_go_algorithm() {
        let mut config = ClientConfig::new();
        let mut sasl = KafkaSasl {
            enabled: true,
            ..Default::default()
        };
        assert!(apply_auth(&mut config, &KafkaTls::default(), &sasl).is_err());
        sasl.algorithm = "plain".into();
        apply_auth(&mut config, &KafkaTls::default(), &sasl).unwrap();
        assert_eq!(config.get("sasl.mechanism"), Some("PLAIN"));
    }

    #[test]
    fn app_topics_resolves_topic_and_dlq_brokers() {
        let mut cfg = KafkaConfig::default();
        cfg.clusters.insert(
            "test".into(),
            KafkaClusterConfig {
                brokers: vec!["kafka".into()],
            },
        );
        cfg.topics.insert(
            "cadence-visibility-dev".into(),
            KafkaTopicConfig {
                cluster: "test".into(),
            },
        );
        cfg.topics.insert(
            "cadence-visibility-dev-dlq".into(),
            KafkaTopicConfig {
                cluster: "test".into(),
            },
        );
        cfg.applications.insert(
            "visibility".into(),
            KafkaTopicList {
                topic: "cadence-visibility-dev".into(),
                dlq_topic: "cadence-visibility-dev-dlq".into(),
            },
        );
        let t = app_topics(&cfg, "visibility").unwrap();
        assert_eq!(t.brokers, vec!["kafka:9092".to_string()]);
        assert_eq!(t.dlq_topic, "cadence-visibility-dev-dlq");
        assert!(app_topics(&cfg, "domain").is_err());
    }
}
