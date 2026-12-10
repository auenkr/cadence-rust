//! Go `common/persistence/client/factory.go` `NewVisibilityManager` (write side): wraps the DB
//! visibility writer and, when `persistence.advancedVisibilityStore` is set, the Kafka-backed
//! ES/OpenSearch writer into a `visibilityHybridManager`.
use std::collections::HashMap;
use std::sync::Arc;

use cadence_service_core::config::{KafkaConfig, PinotVisibilityConfig};
#[cfg(feature = "kafka")]
use cadence_service_core::pinot::client::PinotClient;
#[cfg(feature = "kafka")]
use cadence_service_core::pinot::store::PinotVisibilityStore;
#[cfg(feature = "kafka")]
use cadence_service_core::pinot::validator::VisibilityQueryValidator;

use crate::wiring::persistence::es_visibility::HybridVisibilityWriter;
#[cfg(feature = "kafka")]
use crate::wiring::persistence::es_visibility::{EsVisibilityWriter, KafkaProducer};
#[cfg(feature = "kafka")]
use crate::wiring::persistence::pinot_visibility::PinotVisibilityWriter;
use crate::wiring::persistence::visibility::VisibilityWriter;

/// Go `constants.VisibilityAppName`.
#[cfg(feature = "kafka")]
const VISIBILITY_APP_NAME: &str = "visibility";

pub async fn build_visibility_writer(
    db: Arc<dyn VisibilityWriter>,
    advanced_visibility_store: &str,
    kafka: &KafkaConfig,
    write_mode: Arc<dyn Fn() -> String + Send + Sync>,
    pinot: Option<&PinotVisibilityConfig>,
) -> anyhow::Result<Arc<dyn VisibilityWriter>> {
    let mut mgrs: HashMap<String, Arc<dyn VisibilityWriter>> = HashMap::new();
    mgrs.insert("db".to_string(), db);
    #[cfg(feature = "kafka")]
    {
        // Go NewVisibilityManager: pinot uses db + pinot (+ es when
        // `pinot.migration.enabled`, the triple-write migration).
        let modes: Vec<&str> = match advanced_visibility_store {
            "" => vec![],
            "es-visibility" => vec!["es"],
            "os-visibility" => vec!["os"],
            "pinot-visibility" => {
                let cfg = pinot.ok_or_else(|| {
                    anyhow::anyhow!("pinot-visibility store requires a pinot datastore config")
                })?;
                if cfg.migration.enabled {
                    vec!["pinot", "es"]
                } else {
                    vec!["pinot"]
                }
            }
            other => {
                anyhow::bail!("unsupported advanced visibility store {other:?} for Rust History")
            }
        };
        for mode in modes {
            let app = if mode == "pinot" {
                cadence_service_core::pinot::PINOT_VISIBILITY_APP_NAME
            } else {
                VISIBILITY_APP_NAME
            };
            let (topic, brokers) = kafka.producer_target(app).map_err(|e| anyhow::anyhow!(e))?;
            let tls = crate::wiring::persistence::kafka_auth::client_config(&kafka.tls)?;
            let sasl = crate::wiring::persistence::kafka_auth::sasl_config(&kafka.sasl)?;
            let producer = Arc::new(KafkaProducer::with_auth(brokers, topic, tls, sasl));
            // Go `NewSyncProducer` fails service start when the brokers/topic are unreachable.
            producer.connect_eager().await?;
            let writer: Arc<dyn VisibilityWriter> = if mode == "pinot" {
                let reader = pinot.map(|c| {
                    PinotVisibilityStore::new(
                        PinotClient::from_config(&c.broker, &c.table, &c.service_name),
                        VisibilityQueryValidator::new(
                            cadence_api::search_attributes::default_indexed_keys(),
                            None,
                        ),
                    )
                });
                Arc::new(PinotVisibilityWriter::new(producer, reader))
            } else {
                Arc::new(EsVisibilityWriter::new(producer))
            };
            mgrs.insert(mode.to_string(), writer);
        }
    }
    #[cfg(not(feature = "kafka"))]
    {
        let _ = (kafka, pinot);
        anyhow::ensure!(
            advanced_visibility_store.is_empty(),
            "advancedVisibilityStore requires Kafka support"
        );
    }
    Ok(Arc::new(HybridVisibilityWriter::new(mgrs, write_mode)))
}
