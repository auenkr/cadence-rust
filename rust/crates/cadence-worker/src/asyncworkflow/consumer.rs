//! Port of Go `common/asyncworkflow/queue/consumer/{default_consumer.go,errors.go}`.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cadence_api::service_types::SignalWithStartWorkflowExecutionAsyncRequest;
use cadence_api::types::StartWorkflowExecutionAsyncRequest;
use cadence_common::ExponentialRetryPolicy;
use cadence_service_core::matching_metrics::HistogramSpec;
use cadence_thrift::value::{read_struct, FromThrift, Struct, Value};
use cadence_thrift::Reader;

use crate::client::CadenceClient;
use crate::messaging::kafka::KafkaConsumer;
use crate::messaging::Message;
use crate::metrics::{self, Sink};

/// Go `defaultShutdownTimeout`.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
/// Go `defaultStartWFTimeout`.
pub const DEFAULT_START_WF_TIMEOUT: Duration = Duration::from_secs(3);
/// Go `defaultConcurrency`.
pub const DEFAULT_CONCURRENCY: usize = 100;

/// Go `metrics.AsyncWorkflowConsumerScope`.
pub const SCOPE: &str = "AsyncWorkflowConsumer";
pub const CONSUMER_COUNT: &str = "async_workflow_consumer_count";
const PROCESS_MSG_LATENCY: &str = "async_workflow_process_msg_latency";
const PROCESS_MSG_LATENCY_NS: &str = "async_workflow_process_msg_latency_ns";
const FAILURE_CORRUPT_MSG: &str = "async_workflow_failure_corrupt_msg";
const FAILURE_BY_FRONTEND: &str = "async_workflow_failure_by_frontend";
const SUCCESS: &str = "async_workflow_success";
const REQUEST_TYPE_TAG: &str = "async_wf_request_type";

/// Go `codec.ThriftRWEncoder.Decode` (preamble version 0x59).
fn decode_versioned(b: &[u8]) -> Result<Struct, String> {
    let Some((&version, rest)) = b.split_first() else {
        return Err("Missing binary encoding version.".into());
    };
    if version != 0x59 {
        return Err("Invalid binary encoding version.".into());
    }
    read_struct(&mut Reader::new(rest)).map_err(|e| e.to_string())
}

/// Go `sqlblobs.AsyncRequestMessage`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AsyncRequestMessage {
    pub partition_key: Option<String>,
    pub request_type: Option<i32>,
    /// `shared.Header.fields`; `None` when the header or its map is nil.
    pub header: Option<Vec<(String, Vec<u8>)>>,
    pub encoding: Option<String>,
    pub payload: Vec<u8>,
}

fn utf8(v: &Value) -> Result<String, String> {
    match v {
        Value::Bytes(b) => String::from_utf8(b.clone()).map_err(|e| e.to_string()),
        _ => Err("unexpected thrift type for string field".into()),
    }
}

impl AsyncRequestMessage {
    pub fn decode(b: &[u8]) -> Result<Self, String> {
        let s = decode_versioned(b)?;
        let mut out = Self::default();
        for (id, v) in &s.fields {
            match (id, v) {
                (10, v) => out.partition_key = Some(utf8(v)?),
                (12, Value::I32(t)) => out.request_type = Some(*t),
                (14, Value::Struct(h)) => {
                    for (hid, hv) in &h.fields {
                        if let (10, Value::Map(entries)) = (hid, hv) {
                            let mut fields = Vec::new();
                            for (k, v) in entries {
                                let Value::Bytes(v) = v else {
                                    return Err("unexpected thrift type for header value".into());
                                };
                                fields.push((utf8(k)?, v.clone()));
                            }
                            out.header = Some(fields);
                        }
                    }
                }
                (16, v) => out.encoding = Some(utf8(v)?),
                (18, Value::Bytes(p)) => out.payload = p.clone(),
                _ => {}
            }
        }
        Ok(out)
    }

    /// Go `AsyncRequestType.String()` of `GetType()`.
    pub fn type_name(&self) -> String {
        match self.request_type.unwrap_or(0) {
            0 => "StartWorkflowExecutionAsyncRequest".into(),
            1 => "SignalWithStartWorkflowExecutionAsyncRequest".into(),
            n => format!("AsyncRequestType({n})"),
        }
    }

    /// Go `getYARPCOptions`: header fields sorted by key.
    pub fn sorted_headers(&self) -> Vec<(String, Vec<u8>)> {
        let mut h = self.header.clone().unwrap_or_default();
        h.sort_by(|a, b| a.0.cmp(&b.0));
        h
    }
}

/// Go `decodeStartWorkflowRequest` / `decodeSignalWithStartWorkflowRequest`.
fn decode_payload<T: FromThrift>(payload: &[u8], encoding: &str) -> Result<T, String> {
    if encoding != "thriftrw" {
        return Err(format!("unsupported encoding: {encoding}"));
    }
    let s = decode_versioned(payload)?;
    T::from_thrift(&s).map_err(|e| e.to_string())
}

/// Go `common.IsServiceTransientError` over gRPC status codes.
pub fn is_service_transient(status: &tonic::Status) -> bool {
    use tonic::Code;
    match status.code() {
        Code::Internal | Code::Unavailable | Code::Unknown | Code::Cancelled => true,
        Code::ResourceExhausted => is_service_busy(status),
        _ => false,
    }
}

fn is_service_busy(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && crate::scheduler::activity::status_detail(status)
            .is_some_and(|d| d.type_url.ends_with("uber.cadence.api.v1.ServiceBusyError"))
}

/// Go `callFrontendWithRetries`: ThrottleRetry with the frontend retry
/// policy (200ms initial, 5s max, 15s expiry), ServiceBusy throttle policy
/// (1s initial, 10s max, no expiry) and `IsServiceTransientError`.
#[allow(clippy::result_large_err)]
pub async fn call_frontend_with_retries<F, Fut>(
    cancel: &tokio::sync::watch::Receiver<bool>,
    mut op: F,
) -> Result<(), tonic::Status>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), tonic::Status>>,
{
    let policy = ExponentialRetryPolicy::new(Duration::from_millis(200))
        .with_maximum_interval(Duration::from_secs(5))
        .with_expiration_interval(Duration::from_secs(15));
    let throttle = ExponentialRetryPolicy::new(Duration::from_secs(1))
        .with_maximum_interval(Duration::from_secs(10))
        .with_expiration_interval(Duration::ZERO);
    let mut r = cadence_common::Retrier::new(policy);
    let mut t = cadence_common::Retrier::new(throttle);
    let mut cancel = cancel.clone();
    let mut err: Option<tonic::Status> = None;
    loop {
        let prev = err.take();
        let e = match op().await {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        if !is_service_transient(&e) {
            return Err(prev.unwrap_or(e));
        }
        let Some(mut next) = r.next_backoff(&mut rand::thread_rng()) else {
            return Err(prev.unwrap_or(e));
        };
        if is_service_busy(&e) {
            if let Some(tb) = t.next_backoff(&mut rand::thread_rng()) {
                next = next.max(tb);
            }
        }
        if *cancel.borrow() {
            return Err(prev.unwrap_or(e));
        }
        tokio::select! {
            _ = cancel.changed() => return Err(prev.unwrap_or(e)),
            _ = tokio::time::sleep(next) => {}
        }
        err = Some(e);
    }
}

fn with_headers<T>(req: T, headers: &[(String, Vec<u8>)], timeout: Duration) -> tonic::Request<T> {
    let mut r = tonic::Request::new(req);
    r.set_timeout(timeout);
    for (k, v) in headers {
        if let (Ok(k), Ok(v)) = (
            tonic::metadata::MetadataKey::from_bytes(k.as_bytes()),
            tonic::metadata::MetadataValue::try_from(v.as_slice()),
        ) {
            r.metadata_mut().insert(k, v);
        }
    }
    r
}

/// Go `DefaultConsumer`.
pub struct DefaultConsumer {
    queue_id: String,
    inner: Arc<KafkaConsumer>,
    frontend: CadenceClient,
    metrics: Sink,
    cancel: tokio::sync::watch::Sender<bool>,
    loops: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    shutdown_timeout: Duration,
    start_wf_timeout: Duration,
    concurrency: usize,
}

struct Processor {
    queue_id: String,
    frontend: CadenceClient,
    metrics: Sink,
    cancel: tokio::sync::watch::Receiver<bool>,
    start_wf_timeout: Duration,
}

impl DefaultConsumer {
    /// Go `consumer.New`.
    pub fn new(
        queue_id: String,
        inner: KafkaConsumer,
        frontend: CadenceClient,
        metrics: Sink,
    ) -> Self {
        let (cancel, _) = tokio::sync::watch::channel(false);
        Self {
            queue_id,
            inner: Arc::new(inner),
            frontend,
            metrics,
            cancel,
            loops: Mutex::new(Vec::new()),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            start_wf_timeout: DEFAULT_START_WF_TIMEOUT,
            concurrency: DEFAULT_CONCURRENCY,
        }
    }

    /// Go `Start`.
    pub fn start(&self) -> Result<(), String> {
        self.inner.start()?;
        let processor = Arc::new(Processor {
            queue_id: self.queue_id.clone(),
            frontend: self.frontend.clone(),
            metrics: self.metrics.clone(),
            cancel: self.cancel.subscribe(),
            start_wf_timeout: self.start_wf_timeout,
        });
        let mut loops = self.loops.lock().unwrap_or_else(|e| e.into_inner());
        for _ in 0..self.concurrency {
            let rx = self.inner.messages();
            let p = processor.clone();
            let mut cancel = self.cancel.subscribe();
            loops.push(tokio::spawn(async move {
                loop {
                    let msg = {
                        let mut rx = rx.lock().await;
                        tokio::select! {
                            _ = cancel.changed() => None,
                            m = rx.recv() => match m {
                                Some(m) => Some(m),
                                None => {
                                    eprintln!("Consumer channel closed");
                                    return;
                                }
                            },
                        }
                    };
                    match msg {
                        Some(m) => p.process_message(m).await,
                        None => {
                            eprintln!("Consumer context done so terminating loop");
                            return;
                        }
                    }
                }
            }));
        }
        eprintln!(
            "Started consumer queue={} concurrency={}",
            self.queue_id, self.concurrency
        );
        Ok(())
    }

    /// Go `Stop`.
    pub async fn stop(&self) {
        eprintln!("Stopping consumer queue={}", self.queue_id);
        let _ = self.cancel.send(true);
        let loops = std::mem::take(&mut *self.loops.lock().unwrap_or_else(|e| e.into_inner()));
        let all = async {
            for l in loops {
                let _ = l.await;
            }
        };
        if tokio::time::timeout(self.shutdown_timeout, all)
            .await
            .is_err()
        {
            eprintln!(
                "Consumer timed out on shutdown queue={} timeout={:?}",
                self.queue_id, self.shutdown_timeout
            );
            return;
        }
        self.inner.stop().await;
        eprintln!("Stopped consumer queue={}", self.queue_id);
    }
}

impl Processor {
    /// Go `processMessage`.
    async fn process_message(&self, msg: Message) {
        let start = Instant::now();
        self.process_inner(&msg).await;
        let d = start.elapsed();
        metrics::record_timer(&*self.metrics, SCOPE, PROCESS_MSG_LATENCY, d);
        metrics::record_histogram_tagged(
            &*self.metrics,
            SCOPE,
            PROCESS_MSG_LATENCY_NS,
            d,
            HistogramSpec::GoLow1ms100s,
            &[],
        );
    }

    async fn process_inner(&self, msg: &Message) {
        let ctx = format!(
            "queue={} partition={} offset={}",
            self.queue_id, msg.partition, msg.offset
        );
        let request = match AsyncRequestMessage::decode(&msg.value) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Failed to decode message {ctx}: {e}");
                metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_CORRUPT_MSG, &[]);
                if let Err(e) = msg.nack().await {
                    eprintln!("Failed to nack message {ctx}: {e}");
                }
                return;
            }
        };
        let (tags, result) = self.process_request(&request).await;
        if let Err(err) = result {
            eprintln!("Failed to process message {ctx} {tags}: {err}");
            if let Err(e) = msg.nack().await {
                eprintln!("Failed to nack message {ctx} {tags} original-error={err}: {e}");
            }
            return;
        }
        if let Err(e) = msg.ack().await {
            eprintln!("Failed to ack message {ctx} {tags}: {e}");
        }
        eprintln!("Processed message successfully {ctx} {tags}");
    }

    /// Go `processRequest`. Returns log tags and the error.
    async fn process_request(&self, request: &AsyncRequestMessage) -> (String, Result<(), String>) {
        let request_type = request.type_name();
        let mut tags = format!("async-wf-request-type={request_type}");
        let rt_tag = [(REQUEST_TYPE_TAG, request_type.as_str())];
        let encoding = request.encoding.clone().unwrap_or_default();
        let headers = request.sorted_headers();
        match request.request_type.unwrap_or(0) {
            0 => {
                let req = match decode_payload::<StartWorkflowExecutionAsyncRequest>(
                    &request.payload,
                    &encoding,
                ) {
                    Ok(r) => r.request.unwrap_or_default(),
                    Err(e) => {
                        metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_CORRUPT_MSG, &rt_tag);
                        return (tags, Err(e));
                    }
                };
                let domain = req.domain.clone();
                let scope_tags = [
                    (REQUEST_TYPE_TAG, request_type.as_str()),
                    ("domain", domain.as_str()),
                ];
                tags.push_str(&format!(
                    " wf-domain-name={domain} wf-id={}",
                    req.workflow_id
                ));
                let proto = cadence_proto::convert::client::start_request_out(req);
                let run_id = Arc::new(Mutex::new(String::new()));
                let res = call_frontend_with_retries(&self.cancel, || {
                    let mut api = self.frontend.workflow_api();
                    let r = with_headers(proto.clone(), &headers, self.start_wf_timeout);
                    let run_id = run_id.clone();
                    async move {
                        match api.start_workflow_execution(r).await {
                            Ok(resp) => {
                                *run_id.lock().unwrap_or_else(|e| e.into_inner()) =
                                    resp.into_inner().run_id;
                                Ok(())
                            }
                            Err(s) => already_started_ok(s),
                        }
                    }
                })
                .await;
                if let Err(e) = res {
                    metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_BY_FRONTEND, &scope_tags);
                    return (
                        tags,
                        Err(format!(
                            "start workflow execution failed after all attempts: {}",
                            e.message()
                        )),
                    );
                }
                tags.push_str(&format!(
                    " wf-run-id={}",
                    run_id.lock().unwrap_or_else(|e| e.into_inner())
                ));
                metrics::inc_counter(&*self.metrics, SCOPE, SUCCESS, &scope_tags);
            }
            1 => {
                let req = match decode_payload::<SignalWithStartWorkflowExecutionAsyncRequest>(
                    &request.payload,
                    &encoding,
                ) {
                    Ok(r) => r.request.unwrap_or_default(),
                    Err(e) => {
                        // Go increments on c.scope (no request type tag) here.
                        metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_CORRUPT_MSG, &[]);
                        return (tags, Err(e));
                    }
                };
                let domain = req.domain.clone();
                // Go: c.scope.Tagged(DomainTag) (no request type tag).
                let scope_tags = [("domain", domain.as_str())];
                tags.push_str(&format!(
                    " wf-domain-name={domain} wf-id={}",
                    req.workflow_id
                ));
                let proto = cadence_proto::convert::client::signal_with_start_request_out(req);
                let run_id = Arc::new(Mutex::new(String::new()));
                let res = call_frontend_with_retries(&self.cancel, || {
                    let mut api = self.frontend.workflow_api();
                    let r = with_headers(proto.clone(), &headers, self.start_wf_timeout);
                    let run_id = run_id.clone();
                    async move {
                        match api.signal_with_start_workflow_execution(r).await {
                            Ok(resp) => {
                                *run_id.lock().unwrap_or_else(|e| e.into_inner()) =
                                    resp.into_inner().run_id;
                                Ok(())
                            }
                            Err(s) => already_started_ok(s),
                        }
                    }
                })
                .await;
                if let Err(e) = res {
                    metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_BY_FRONTEND, &scope_tags);
                    return (
                        tags,
                        Err(format!(
                            "signal with start workflow execution failed after all attempts: {}",
                            e.message()
                        )),
                    );
                }
                metrics::inc_counter(&*self.metrics, SCOPE, SUCCESS, &scope_tags);
                tags.push_str(&format!(
                    " wf-run-id={}",
                    run_id.lock().unwrap_or_else(|e| e.into_inner())
                ));
            }
            _ => {
                metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_CORRUPT_MSG, &[]);
                return (
                    tags,
                    Err(format!("unsupported request type: {request_type}")),
                );
            }
        }
        (tags, Ok(()))
    }
}

/// Go: `WorkflowExecutionAlreadyStartedError` is treated as success.
#[allow(clippy::result_large_err)]
fn already_started_ok(s: tonic::Status) -> Result<(), tonic::Status> {
    if let Some(run_id) = crate::scheduler::activity::already_started_run_id(&s) {
        eprintln!("Received WorkflowExecutionAlreadyStartedError, treating it as a success run-id={run_id}");
        return Ok(());
    }
    Err(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_thrift::value::{write_struct, ToThrift};
    use cadence_thrift::Writer;

    fn versioned(s: &Struct) -> Vec<u8> {
        let mut w = Writer::new();
        write_struct(&mut w, s);
        let mut out = vec![0x59];
        out.extend(w.into_bytes());
        out
    }

    fn message(request_type: i32, encoding: &str, payload: Vec<u8>) -> Vec<u8> {
        versioned(&Struct {
            fields: vec![
                (10, Value::Bytes(b"wid".to_vec())),
                (12, Value::I32(request_type)),
                (
                    14,
                    Value::Struct(Struct {
                        fields: vec![(
                            10,
                            Value::Map(vec![
                                (Value::Bytes(b"z".to_vec()), Value::Bytes(b"2".to_vec())),
                                (Value::Bytes(b"a".to_vec()), Value::Bytes(b"1".to_vec())),
                            ]),
                        )],
                    }),
                ),
                (16, Value::Bytes(encoding.as_bytes().to_vec())),
                (18, Value::Bytes(payload)),
            ],
        })
    }

    #[test]
    fn decodes_go_async_request_message() {
        let start = StartWorkflowExecutionAsyncRequest {
            request: Some(cadence_api::types::StartWorkflowExecutionRequest {
                domain: "d".into(),
                workflow_id: "wid".into(),
                ..Default::default()
            }),
        };
        let raw = message(0, "thriftrw", versioned(&start.to_thrift()));
        let m = AsyncRequestMessage::decode(&raw).unwrap();
        assert_eq!(m.partition_key.as_deref(), Some("wid"));
        assert_eq!(m.type_name(), "StartWorkflowExecutionAsyncRequest");
        assert_eq!(
            m.sorted_headers(),
            vec![("a".into(), b"1".to_vec()), ("z".into(), b"2".to_vec())]
        );
        let decoded: StartWorkflowExecutionAsyncRequest =
            decode_payload(&m.payload, m.encoding.as_deref().unwrap()).unwrap();
        assert_eq!(decoded, start);
    }

    #[test]
    fn go_decode_errors() {
        assert_eq!(
            AsyncRequestMessage::decode(&[]).unwrap_err(),
            "Missing binary encoding version."
        );
        assert_eq!(
            AsyncRequestMessage::decode(&[1, 0]).unwrap_err(),
            "Invalid binary encoding version."
        );
        assert_eq!(
            decode_payload::<StartWorkflowExecutionAsyncRequest>(&[0x59, 0], "json").unwrap_err(),
            "unsupported encoding: json"
        );
        let m = AsyncRequestMessage::decode(&message(7, "thriftrw", vec![])).unwrap();
        assert_eq!(m.type_name(), "AsyncRequestType(7)");
        assert_eq!(
            AsyncRequestMessage::default().type_name(),
            "StartWorkflowExecutionAsyncRequest"
        );
    }

    #[test]
    fn transient_errors_match_go() {
        assert!(is_service_transient(&tonic::Status::internal("x")));
        assert!(is_service_transient(&tonic::Status::unavailable("x")));
        assert!(is_service_transient(&tonic::Status::unknown("x")));
        assert!(is_service_transient(&tonic::Status::cancelled("x")));
        assert!(!is_service_transient(&tonic::Status::invalid_argument("x")));
        assert!(!is_service_transient(&tonic::Status::resource_exhausted(
            "x"
        )));
        assert!(!is_service_transient(&tonic::Status::deadline_exceeded(
            "x"
        )));
    }

    #[tokio::test]
    async fn retries_transient_then_stops_on_non_transient() {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let mut calls = 0;
        let res = call_frontend_with_retries(&rx, || {
            calls += 1;
            let n = calls;
            async move {
                if n == 1 {
                    Err(tonic::Status::unavailable("first"))
                } else {
                    Err(tonic::Status::invalid_argument("second"))
                }
            }
        })
        .await;
        assert_eq!(calls, 2);
        // Go returns the previous error in preference to the last one.
        assert_eq!(res.unwrap_err().message(), "first");
    }
}
