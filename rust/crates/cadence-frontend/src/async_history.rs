//! Frontend producer for Go's History-backed async workflow queue.
#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use cadence_api::errors::CadenceError;
use cadence_proto::{api, history};
use cadence_service_core::config::HISTORY_ASYNC_QUEUE_TYPE;
use cadence_service_core::matching_metrics::{
    HistogramSpec, MetricEvent, MetricKind, MetricSink, MetricValue, CADENCE_CLIENT_ERRORS,
    CADENCE_CLIENT_LATENCY, CADENCE_CLIENT_LATENCY_NS, CADENCE_CLIENT_REQUESTS, OPERATION_TAG,
};

use crate::async_publisher::{
    encode_async_request_message, AsyncMessageProducer, ProducerFuture, ProducerMessage,
};
use crate::async_queue::AsyncWorkflowQueue;
use crate::workflow_backend::bad_request;
use crate::workflow_matching::workflow_id_to_history_shard;

pub(crate) struct HistoryQueue;

impl AsyncWorkflowQueue for HistoryQueue {
    fn id(&self) -> &str {
        HISTORY_ASYNC_QUEUE_TYPE
    }
}

#[tonic::async_trait]
pub trait HistoryQueueClient: Send + Sync {
    async fn enqueue(
        &self,
        request: history::EnqueueAsyncWorkflowMessageRequest,
    ) -> Result<(), CadenceError>;
}

pub(crate) struct HistoryProducer {
    client: Arc<dyn HistoryQueueClient>,
    num_history_shards: i32,
    metrics: Arc<dyn MetricSink>,
}

impl HistoryProducer {
    pub(crate) fn new(
        client: Option<Arc<dyn HistoryQueueClient>>,
        num_history_shards: i32,
        metrics: Arc<dyn MetricSink>,
    ) -> anyhow::Result<Self> {
        let client = client.ok_or_else(|| anyhow::anyhow!("history client is required"))?;
        anyhow::ensure!(
            num_history_shards > 0,
            "number of history shards must be positive"
        );
        Ok(Self {
            client,
            num_history_shards,
            metrics,
        })
    }

    async fn enqueue(&self, message: ProducerMessage) -> Result<(), CadenceError> {
        if message.domain_name.is_empty() {
            return Err(bad_request(
                "Domain is required for async requests on a history-backed queue.",
            ));
        }
        if message.request_id.is_empty() {
            return Err(bad_request(
                "RequestID is required for async requests on a history-backed queue.",
            ));
        }
        let request_type = match message.request_type {
            0 => history::AsyncWorkflowRequestType::StartWorkflowExecution,
            1 => history::AsyncWorkflowRequestType::SignalWithStartWorkflowExecution,
            other => {
                return Err(bad_request(format!(
                    "unsupported async request type AsyncRequestType({other})"
                )))
            }
        };
        let data = encode_async_request_message(&message);
        let shard_id =
            workflow_id_to_history_shard(&message.partition_key, self.num_history_shards);
        let result = self
            .client
            .enqueue(history::EnqueueAsyncWorkflowMessageRequest {
                shard_id,
                domain_name: message.domain_name,
                workflow_id: message.partition_key.clone(),
                request_id: message.request_id,
                request_type: request_type as i32,
                payload: Some(api::DataBlob {
                    encoding_type: api::EncodingType::Thriftrw as i32,
                    data,
                    checksum: Vec::new(),
                }),
            })
            .await;
        if let Err(error) = &result {
            tracing::debug!(
                shard_id,
                workflow_id = %message.partition_key,
                %error,
                "Failed to enqueue async workflow message"
            );
        }
        result
    }
}

impl AsyncMessageProducer for HistoryProducer {
    fn publish(&self, message: ProducerMessage) -> ProducerFuture<'_> {
        Box::pin(async move {
            let tags = BTreeMap::from([
                (
                    OPERATION_TAG.to_owned(),
                    "MessagingClientPublish".to_owned(),
                ),
                ("topic".to_owned(), HISTORY_ASYNC_QUEUE_TYPE.to_owned()),
            ]);
            let record = |name, kind, value, histogram| {
                self.metrics.record(MetricEvent {
                    name,
                    kind,
                    value,
                    tags: tags.clone(),
                    histogram,
                });
            };
            record(
                CADENCE_CLIENT_REQUESTS,
                MetricKind::Counter,
                MetricValue::Count(1),
                None,
            );
            let started = Instant::now();
            let result = self.enqueue(message).await;
            let latency = MetricValue::Duration(started.elapsed());
            record(
                CADENCE_CLIENT_LATENCY,
                MetricKind::Timer,
                latency.clone(),
                None,
            );
            record(
                CADENCE_CLIENT_LATENCY_NS,
                MetricKind::Histogram,
                latency,
                Some(HistogramSpec::GoLow1ms100s),
            );
            if result.is_err() {
                record(
                    CADENCE_CLIENT_ERRORS,
                    MetricKind::Counter,
                    MetricValue::Count(1),
                    None,
                );
            }
            result.map_err(anyhow::Error::new)
        })
    }

    fn close(&self) -> anyhow::Result<()> {
        Ok(())
    }
}
