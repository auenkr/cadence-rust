//! Port of Go `service/worker/indexer/esProcessor.go`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::bulk::{
    AfterFn, BulkParams, BulkProcessor, BulkRequest, EsEndpoint, GenericError, ItemResult,
    RequestType,
};
use super::es_response::{is_response_retriable, is_response_success};
use super::message::decode;
use super::{
    ES_PROCESSOR_CORRUPTED_DATA, ES_PROCESSOR_FAILURES, ES_PROCESSOR_PROCESS_MSG_LATENCY,
    ES_PROCESSOR_PROCESS_MSG_LATENCY_HISTOGRAM, ES_PROCESSOR_REQUESTS, ES_PROCESSOR_RETRIES,
    ES_PROCESSOR_SCOPE,
};
use crate::messaging::Message;
use crate::metrics::Sink;

/// Go `kafkaMessageWithMetrics`: the message plus its add time.
type Pending = (Message, std::time::Instant);

/// Go `ESProcessorImpl`.
pub struct EsProcessor {
    bulk: Arc<BulkProcessor>,
    state: Arc<State>,
}

struct State {
    map_to_kafka_msg: Mutex<HashMap<String, Pending>>,
    metrics: Sink,
}

impl State {
    fn inc(&self, name: &'static str) {
        crate::metrics::inc_counter(self.metrics.as_ref(), ES_PROCESSOR_SCOPE, name, &[]);
    }

    fn get(&self, key: &str) -> Option<Pending> {
        self.map_to_kafka_msg
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    /// Go `ackKafkaMsgHelper`.
    async fn complete(&self, key: &str, nack: bool) {
        let Some((msg, start)) = self.get(key) else {
            return;
        };
        let _ = if nack {
            msg.nack().await
        } else {
            msg.ack().await
        };
        // Go kafkaMessageWithMetrics.Ack/Nack: stopwatch from Add + histogram.
        crate::metrics::record_timer_and_histogram(
            self.metrics.as_ref(),
            ES_PROCESSOR_SCOPE,
            ES_PROCESSOR_PROCESS_MSG_LATENCY,
            ES_PROCESSOR_PROCESS_MSG_LATENCY_HISTOGRAM,
            start.elapsed(),
        );
        self.map_to_kafka_msg
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
    }

    /// Go `getMsgWithInfo`.
    fn info(&self, key: &str) -> (String, String, String) {
        match self.get(key).map(|(m, _)| decode(&m.value)) {
            Some(Ok(m)) => (
                m.workflow_id().into(),
                m.run_id().into(),
                m.domain_id().into(),
            ),
            Some(Err(e)) => {
                eprintln!("failed to deserialize kafka message. error={e}");
                Default::default()
            }
            None => Default::default(),
        }
    }

    /// Go `bulkAfterAction`.
    async fn after(
        &self,
        requests: Vec<BulkRequest>,
        result: Result<Vec<ItemResult>, GenericError>,
    ) {
        // Go bulkBeforeAction (counted once per commit, here with the after callback).
        crate::metrics::add_counter(
            self.metrics.as_ref(),
            ES_PROCESSOR_SCOPE,
            ES_PROCESSOR_REQUESTS,
            requests.len() as i64,
            &[],
        );
        let items = match result {
            Err(err) => {
                let retryable = is_response_retriable(err.status);
                for request in &requests {
                    if retryable {
                        eprintln!(
                            "Error commit bulk request. ES request failed and is retryable error={} request={}",
                            err.details, request.id
                        );
                        self.inc(ES_PROCESSOR_FAILURES);
                        continue;
                    }
                    let key = &request.key;
                    if key.is_empty() {
                        continue;
                    }
                    let (wid, rid, domain) = self.info(key);
                    if err.status == 409 {
                        if rand::random::<u32>().is_multiple_of(100) {
                            eprintln!("Request encountered a version conflict. Acknowledging to prevent retry. wid={wid} rid={rid} domain={domain}");
                        }
                        self.complete(key, false).await;
                        continue;
                    } else if err.status == 404 {
                        if request.request_type == RequestType::Delete {
                            eprintln!("Document has been deleted. Acknowledging to prevent retry. wid={wid} rid={rid} domain={domain}");
                            self.complete(key, false).await;
                            continue;
                        }
                        // Go: a non-delete 404 logs "Get request source err." and counts corrupted data.
                        eprintln!("Get request source err. request={}", request.id);
                        self.inc(ES_PROCESSOR_CORRUPTED_DATA);
                    }
                    eprintln!(
                        "Error commit bulk request. ES request failed and is not retryable status={} wid={wid} rid={rid} domain={domain}",
                        err.status
                    );
                    self.complete(key, true).await;
                    self.inc(ES_PROCESSOR_FAILURES);
                }
                return;
            }
            Ok(items) => items,
        };
        // Go indexes response items by request position; a retried bulk can return
        // fewer items than requests (Go would panic), so stop at the shorter list.
        for (request, item) in requests.iter().zip(items.iter()) {
            let key = &request.key;
            if key.is_empty() {
                continue;
            }
            if is_response_success(item.status) {
                self.complete(key, false).await;
            } else if !is_response_retriable(item.status) {
                let (wid, rid, domain) = self.info(key);
                eprintln!(
                    "ES request failed. status={} error={:?} wid={wid} rid={rid} domain={domain}",
                    item.status, item.error
                );
                self.complete(key, true).await;
            } else {
                eprintln!("ES request retried. status={}", item.status);
                self.inc(ES_PROCESSOR_RETRIES);
            }
        }
    }
}

impl EsProcessor {
    /// Go `newESProcessor` + `Start`.
    pub fn start(endpoint: EsEndpoint, params: BulkParams, metrics: Sink) -> Self {
        let state = Arc::new(State {
            map_to_kafka_msg: Mutex::new(HashMap::new()),
            metrics,
        });
        let s = state.clone();
        let after: AfterFn = Arc::new(move |reqs, res| {
            let s = s.clone();
            Box::pin(async move { s.after(reqs, res).await })
        });
        Self {
            bulk: BulkProcessor::start(endpoint, params, after),
            state,
        }
    }

    /// Go `Add`: a duplicate key acks the new Kafka message instead of indexing it.
    pub async fn add(&self, request: BulkRequest, key: String, kafka_msg: Message) {
        let dup = {
            let mut map = self
                .state
                .map_to_kafka_msg
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if map.contains_key(&key) {
                true
            } else {
                map.insert(key.clone(), (kafka_msg.clone(), std::time::Instant::now()));
                false
            }
        };
        if dup {
            let _ = kafka_msg.ack().await;
            return;
        }
        let mut request = request;
        request.key = key;
        self.bulk.add(request).await;
    }

    pub async fn stop(&self) {
        self.bulk.stop().await;
        self.state
            .map_to_kafka_msg
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    #[cfg(test)]
    fn pending(&self) -> usize {
        self.state.map_to_kafka_msg.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messaging::{BoxFuture, Completer};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[derive(Default)]
    struct Count {
        acks: AtomicUsize,
        nacks: AtomicUsize,
    }
    impl Completer for Count {
        fn complete<'a>(&'a self, _m: &'a Message, ack: bool) -> BoxFuture<'a, Result<(), String>> {
            if ack { &self.acks } else { &self.nacks }.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    fn msg(c: &Arc<Count>) -> Message {
        Message {
            key: None,
            value: vec![],
            partition: 0,
            offset: 1,
            generation: 0,
            completer: c.clone(),
        }
    }

    fn req(t: RequestType, key: &str) -> BulkRequest {
        BulkRequest {
            request_type: t,
            index: "i".into(),
            doc_type: "_doc".into(),
            id: "w~r".into(),
            version: 1,
            version_type: "external".into(),
            doc: None,
            key: key.into(),
        }
    }

    #[tokio::test]
    async fn after_routes_statuses() {
        let state = State {
            map_to_kafka_msg: Mutex::new(HashMap::new()),
            metrics: crate::metrics::noop(),
        };
        let c = Arc::new(Count::default());
        for k in ["a", "b", "c", "d", "e"] {
            state
                .map_to_kafka_msg
                .lock()
                .unwrap()
                .insert(k.into(), (msg(&c), std::time::Instant::now()));
        }
        let items = vec![
            ItemResult {
                status: 201,
                error: None,
            },
            ItemResult {
                status: 400,
                error: None,
            },
            ItemResult {
                status: 429,
                error: None,
            },
        ];
        state
            .after(
                vec![
                    req(RequestType::Index, "a"),
                    req(RequestType::Index, "b"),
                    req(RequestType::Index, "c"),
                ],
                Ok(items),
            )
            .await;
        assert_eq!(
            (
                c.acks.load(Ordering::SeqCst),
                c.nacks.load(Ordering::SeqCst)
            ),
            (1, 1)
        );
        state
            .after(
                vec![req(RequestType::Delete, "d")],
                Err(GenericError {
                    status: 404,
                    details: String::new(),
                }),
            )
            .await;
        state
            .after(
                vec![req(RequestType::Index, "e")],
                Err(GenericError {
                    status: 503,
                    details: String::new(),
                }),
            )
            .await;
        assert_eq!(
            (
                c.acks.load(Ordering::SeqCst),
                c.nacks.load(Ordering::SeqCst)
            ),
            (2, 1)
        );
        state
            .after(
                vec![req(RequestType::Index, "e")],
                Err(GenericError {
                    status: -1,
                    details: String::new(),
                }),
            )
            .await;
        assert_eq!(c.nacks.load(Ordering::SeqCst), 2);
        assert_eq!(state.map_to_kafka_msg.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn duplicate_key_is_acked() {
        let cfg = cadence_service_core::config::ElasticSearchConfig {
            url: cadence_service_core::config::EsUrl {
                scheme: "http".into(),
                host: "127.0.0.1:1".into(),
                path: String::new(),
            },
            version: "v7".into(),
            ..Default::default()
        };
        let p = EsProcessor::start(
            EsEndpoint::from_config(&cfg).unwrap(),
            BulkParams {
                name: "t".into(),
                num_workers: 1,
                bulk_actions: 1000,
                bulk_size: 1 << 25,
                flush_interval: Duration::from_secs(3600),
            },
            crate::metrics::noop(),
        );
        let c = Arc::new(Count::default());
        p.add(req(RequestType::Index, "k"), "k".into(), msg(&c))
            .await;
        p.add(req(RequestType::Index, "k"), "k".into(), msg(&c))
            .await;
        assert_eq!(c.acks.load(Ordering::SeqCst), 1);
        assert_eq!(p.pending(), 1);
    }
}
