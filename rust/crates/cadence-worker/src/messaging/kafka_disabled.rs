use std::sync::Arc;

use cadence_service_core::config::KafkaConfig;
use tokio::sync::{mpsc, Mutex};

use super::Message;

pub const KAFKA_UNAVAILABLE: &str = "Kafka is unavailable in this build";

pub enum KafkaConsumer {}

impl KafkaConsumer {
    pub fn new(_config: &KafkaConfig, _application: &str, _consumer: &str) -> Result<Self, String> {
        Err(KAFKA_UNAVAILABLE.into())
    }

    pub fn start(&self) -> Result<(), String> {
        match *self {}
    }

    pub fn messages(&self) -> Arc<Mutex<mpsc::Receiver<Message>>> {
        match *self {}
    }

    pub async fn stop(&self) {
        match *self {}
    }
}
