//! Port of Go `common/asyncworkflow/queue/consumer/{default_consumer.go,errors.go}`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cadence_api::service_types::{
    SignalWithStartWorkflowExecutionAsyncRequest, SignalWithStartWorkflowExecutionRequest,
};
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
    pub domain_name: Option<String>,
    pub request_id: Option<String>,
}

impl AsyncRequestMessage {
    pub fn decode(b: &[u8]) -> Result<Self, String> {
        let s = decode_versioned(b)?;
        let mut out = Self::default();
        for (id, v) in &s.fields {
            match (id, v) {
                (10, Value::Bytes(b)) => {
                    out.partition_key = Some(String::from_utf8_lossy(b).into_owned());
                }
                (12, Value::I32(t)) => out.request_type = Some(*t),
                (14, Value::Struct(h)) => {
                    out.header = None;
                    for (hid, hv) in &h.fields {
                        if let (10, Value::Map(entries)) = (hid, hv) {
                            // The generated Go decoder skips an incompatible map and
                            // uses the last value for a repeated key.
                            let fields: Option<BTreeMap<_, _>> = entries
                                .iter()
                                .map(|(k, v)| match (k, v) {
                                    (Value::Bytes(k), Value::Bytes(v)) => {
                                        Some((String::from_utf8_lossy(k).into_owned(), v.clone()))
                                    }
                                    _ => None,
                                })
                                .collect();
                            out.header = fields.map(|f| f.into_iter().collect());
                        }
                    }
                }
                (16, Value::Bytes(b)) => {
                    out.encoding = Some(String::from_utf8_lossy(b).into_owned());
                }
                (18, Value::Bytes(p)) => out.payload = p.clone(),
                (20, Value::Bytes(b)) => {
                    out.domain_name = Some(String::from_utf8_lossy(b).into_owned());
                }
                (22, Value::Bytes(b)) => {
                    out.request_id = Some(String::from_utf8_lossy(b).into_owned());
                }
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

fn decode_signal_with_start(
    payload: &[u8],
    encoding: &str,
) -> Result<SignalWithStartWorkflowExecutionRequest, String> {
    let wrapper: SignalWithStartWorkflowExecutionAsyncRequest = decode_payload(payload, encoding)?;
    let mut request = wrapper.request.unwrap_or_default();
    // Go's Thrift mapper leaves these fields unset for signal-with-start.
    request.delay_start_seconds = None;
    request.jitter_start_seconds = None;
    Ok(request)
}

fn domain_tag(domain: &str) -> (&str, &str) {
    let value = if domain.is_empty() {
        "_unknown_"
    } else {
        domain
    };
    ("domain", value)
}

/// Go `common.IsServiceTransientError` over gRPC status codes.
pub fn is_service_transient(status: &tonic::Status) -> bool {
    use tonic::Code;
    match status.code() {
        Code::Internal | Code::Unknown | Code::Cancelled => true,
        Code::Unavailable => {
            !has_detail(status, "uber.cadence.shared.v1.RemoteSyncMatchedError")
                && !has_detail(status, "uber.cadence.api.v1.StickyWorkerUnavailableError")
        }
        Code::Aborted => crate::scheduler::activity::status_detail(status).is_some_and(|d| {
            matches!(
                d.type_url.rsplit('/').next(),
                Some(
                    "uber.cadence.shared.v1.ShardOwnershipLostError"
                        | "uber.cadence.shared.v1.TaskListNotOwnedByHostError"
                        | "uber.cadence.shared.v1.SemaphoreNotOwnedByHostError"
                )
            )
        }),
        Code::ResourceExhausted => is_service_busy(status),
        _ => false,
    }
}

fn has_detail(status: &tonic::Status, name: &str) -> bool {
    crate::scheduler::activity::status_detail(status)
        .is_some_and(|d| d.type_url.rsplit('/').next() == Some(name))
}

fn is_service_busy(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::ResourceExhausted
        && has_detail(status, "uber.cadence.api.v1.ServiceBusyError")
}

/// Go `callFrontendWithRetries`: ThrottleRetry with the frontend retry
/// policy (200ms initial, 5s max, 15s expiry), ServiceBusy throttle policy
/// (1s initial, 10s max, no expiry) and `IsServiceTransientError`.
#[allow(clippy::result_large_err)]
pub async fn call_frontend_with_retries<F, Fut>(
    cancel: &tokio::sync::watch::Receiver<bool>,
    attempt_timeout: Duration,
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
        let result = tokio::select! {
            biased;
            _ = cancel.wait_for(|stopping| *stopping) => {
                return Err(prev.unwrap_or_else(|| tonic::Status::cancelled("consumer stopped")));
            }
            result = tokio::time::timeout(attempt_timeout, op()) => {
                result.unwrap_or_else(|_| Err(tonic::Status::deadline_exceeded("frontend request timed out")))
            }
        };
        let e = match result {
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
        tokio::select! {
            biased;
            _ = cancel.wait_for(|stopping| *stopping) => return Err(prev.unwrap_or(e)),
            _ = tokio::time::sleep(next) => {}
        }
        err = Some(e);
    }
}

#[allow(clippy::result_large_err)]
fn with_headers<T>(
    req: T,
    headers: &[(String, Vec<u8>)],
    timeout: Duration,
) -> Result<tonic::Request<T>, tonic::Status> {
    use tonic::metadata::{MetadataKey, MetadataValue};

    // YARPC WithHeader folds keys and allows later options to replace them.
    let headers: std::collections::BTreeMap<_, _> = headers
        .iter()
        .map(|(key, value)| (key.to_lowercase(), value))
        .collect();
    let mut r = tonic::Request::new(req);
    for (key, value) in headers {
        if key.starts_with("rpc-") {
            return Err(tonic::Status::invalid_argument(format!(
                "cannot use reserved header in application headers: {key}"
            )));
        }
        // YARPC addToMetadata omits empty values. gRPC ignores pseudo-headers
        // and uses its own values for transport metadata.
        if value.is_empty()
            || key.starts_with(':')
            || matches!(
                key.as_str(),
                "content-type"
                    | "user-agent"
                    | "grpc-message-type"
                    | "grpc-encoding"
                    | "grpc-message"
                    | "grpc-status"
                    | "grpc-timeout"
                    | "te"
            )
        {
            continue;
        }
        let invalid_key = |_| {
            tonic::Status::internal(format!(
                "header key {key:?} contains illegal characters not in [0-9a-z-_.]"
            ))
        };
        if key.ends_with("-bin") {
            let name = MetadataKey::from_bytes(key.as_bytes()).map_err(invalid_key)?;
            r.metadata_mut()
                .insert_bin(name, MetadataValue::from_bytes(value));
        } else {
            let name = MetadataKey::from_bytes(key.as_bytes()).map_err(invalid_key)?;
            if !value.iter().all(|byte| (b' '..=b'~').contains(byte)) {
                return Err(tonic::Status::internal(format!(
                    "header key {key:?} contains value with non-printable ASCII characters"
                )));
            }
            let metadata = MetadataValue::try_from(value.as_slice())
                .map_err(|error| tonic::Status::internal(error.to_string()))?;
            r.metadata_mut().insert(name, metadata);
        }
    }
    r.set_timeout(timeout);
    Ok(r)
}

/// Go `DefaultConsumer`.
pub struct DefaultConsumer {
    queue_id: String,
    inner: Arc<KafkaConsumer>,
    frontend: CadenceClient,
    metrics: Sink,
    cancel: tokio::sync::watch::Sender<bool>,
    loops: Mutex<Vec<tokio::task::JoinHandle<()>>>,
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
        self.cancel.send_replace(true);
        let loops = std::mem::take(&mut *self.loops.lock().unwrap_or_else(|e| e.into_inner()));
        // Go waits for message processing, including any DLQ publication,
        // before closing the underlying consumer.
        for task in loops {
            let _ = task.await;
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
                    domain_tag(&domain),
                ];
                tags.push_str(&format!(
                    " wf-domain-name={domain} wf-id={}",
                    req.workflow_id
                ));
                let proto = cadence_proto::convert::client::start_request_out(req);
                let run_id = Arc::new(Mutex::new(String::new()));
                let res = call_frontend_with_retries(&self.cancel, self.start_wf_timeout, || {
                    let mut api = self.frontend.client_bean_workflow_api();
                    let r = with_headers(proto.clone(), &headers, self.start_wf_timeout);
                    let run_id = run_id.clone();
                    async move {
                        match api.start_workflow_execution(r?).await {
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
                let req = match decode_signal_with_start(&request.payload, &encoding) {
                    Ok(r) => r,
                    Err(e) => {
                        // Go increments on c.scope (no request type tag) here.
                        metrics::inc_counter(&*self.metrics, SCOPE, FAILURE_CORRUPT_MSG, &[]);
                        return (tags, Err(e));
                    }
                };
                let domain = req.domain.clone();
                // Go: c.scope.Tagged(DomainTag) (no request type tag).
                let scope_tags = [domain_tag(&domain)];
                tags.push_str(&format!(
                    " wf-domain-name={domain} wf-id={}",
                    req.workflow_id
                ));
                let proto = cadence_proto::convert::client::signal_with_start_request_out(req);
                let run_id = Arc::new(Mutex::new(String::new()));
                let res = call_frontend_with_retries(&self.cancel, self.start_wf_timeout, || {
                    let mut api = self.frontend.client_bean_workflow_api();
                    let r = with_headers(proto.clone(), &headers, self.start_wf_timeout);
                    let run_id = run_id.clone();
                    async move {
                        match api.signal_with_start_workflow_execution(r?).await {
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
    use cadence_service_core::matching_metrics::RecordingMetricSink;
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
    fn async_frontend_headers_match_yarpc_wire_metadata() {
        let request = with_headers(
            (),
            &[
                ("Trace-Bin".into(), vec![0, 128, 255]),
                ("X-Caller".into(), b"first".to_vec()),
                ("empty-bin".into(), Vec::new()),
                ("grpc-timeout".into(), b"300m".to_vec()),
                ("x-caller".into(), b"second".to_vec()),
            ],
            Duration::from_secs(10),
        )
        .unwrap();
        let metadata = request.metadata();
        let binary = metadata.get_bin("trace-bin").unwrap().to_bytes().unwrap();
        assert_eq!(binary.as_ref(), &[0, 128, 255]);
        assert_eq!(metadata.get("x-caller").unwrap(), "second");
        assert!(metadata.get_bin("empty-bin").is_none());
        assert_ne!(metadata.get("grpc-timeout").unwrap(), "300m");
    }

    #[test]
    fn async_frontend_headers_reject_reserved_and_malformed_values() {
        let reserved = with_headers(
            (),
            &[("RPC-Caller".into(), b"unexpected".to_vec())],
            Duration::from_secs(10),
        )
        .unwrap_err();
        assert_eq!(reserved.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            reserved.message(),
            "cannot use reserved header in application headers: rpc-caller"
        );

        let invalid = with_headers(
            (),
            &[("trace".into(), vec![0, 255])],
            Duration::from_secs(10),
        )
        .unwrap_err();
        assert_eq!(invalid.code(), tonic::Code::Internal);
        assert!(invalid.message().contains("non-printable ASCII characters"));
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
        assert!(m.domain_name.is_none());
        assert!(m.request_id.is_none());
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
    fn decodes_identity_fields_from_updated_async_request_message() {
        let raw = versioned(&Struct {
            fields: vec![
                (10, Value::Bytes(b"wid".to_vec())),
                (20, Value::Bytes(b"domain".to_vec())),
                (22, Value::Bytes(b"request".to_vec())),
            ],
        });
        let message = AsyncRequestMessage::decode(&raw).unwrap();
        assert_eq!(message.partition_key.as_deref(), Some("wid"));
        assert_eq!(message.domain_name.as_deref(), Some("domain"));
        assert_eq!(message.request_id.as_deref(), Some("request"));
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
    fn signal_with_start_uses_go_thrift_request_conversion() {
        let wrapper = SignalWithStartWorkflowExecutionAsyncRequest {
            request: Some(SignalWithStartWorkflowExecutionRequest {
                domain: "domain".into(),
                workflow_id: "workflow".into(),
                signal_name: "signal".into(),
                signal_input: vec![0xff],
                delay_start_seconds: Some(10),
                jitter_start_seconds: Some(5),
                first_run_at_timestamp: Some(1_000_000_000),
                ..Default::default()
            }),
        };
        let decoded =
            decode_signal_with_start(&versioned(&wrapper.to_thrift()), "thriftrw").unwrap();
        let converted = cadence_proto::convert::client::signal_with_start_request_out(decoded);
        let start = converted.start_request.unwrap();
        assert_eq!(start.workflow_id, "workflow");
        assert_eq!(start.first_run_at.unwrap().seconds, 1);
        assert_eq!(converted.signal_name, "signal");
        assert_eq!(converted.signal_input.unwrap().data, vec![0xff]);
        assert_eq!(start.delay_start, None);
        assert_eq!(start.jitter_start, None);
    }

    #[test]
    fn skips_wrong_wire_types_and_keeps_last_duplicate_header_value() {
        let raw = versioned(&Struct {
            fields: vec![
                (10, Value::Bytes(vec![0xff])),
                (10, Value::I32(42)),
                (16, Value::Bytes(b"thriftrw".to_vec())),
                (16, Value::Bool(false)),
                (
                    14,
                    Value::Struct(Struct {
                        fields: vec![
                            (10, Value::Map(vec![(Value::I32(1), Value::I32(2))])),
                            (
                                10,
                                Value::Map(vec![
                                    (Value::Bytes(b"a".to_vec()), Value::Bytes(b"old".to_vec())),
                                    (Value::Bytes(b"a".to_vec()), Value::Bytes(b"new".to_vec())),
                                ]),
                            ),
                        ],
                    }),
                ),
            ],
        });
        let decoded = AsyncRequestMessage::decode(&raw).unwrap();
        assert_eq!(decoded.encoding.as_deref(), Some("thriftrw"));
        assert_eq!(
            decoded.sorted_headers(),
            vec![("a".into(), b"new".to_vec())]
        );
    }

    #[derive(prost::Message)]
    struct TestStatusDetails {
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }

    fn status_with_test_detail(code: tonic::Code, name: &str) -> tonic::Status {
        use prost::Message as _;
        let details = TestStatusDetails {
            details: vec![prost_types::Any {
                type_url: format!("type.googleapis.com/{name}"),
                value: Vec::new(),
            }],
        };
        tonic::Status::with_details(code, "frontend", details.encode_to_vec().into())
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

    #[test]
    fn frontend_status_details_match_go_retry_classification() {
        use tonic::Code;
        for (code, name, retry) in [
            (
                Code::Aborted,
                "uber.cadence.shared.v1.ShardOwnershipLostError",
                true,
            ),
            (
                Code::Aborted,
                "uber.cadence.shared.v1.TaskListNotOwnedByHostError",
                true,
            ),
            (
                Code::Aborted,
                "uber.cadence.shared.v1.SemaphoreNotOwnedByHostError",
                true,
            ),
            (
                Code::Aborted,
                "uber.cadence.shared.v1.CurrentBranchChangedError",
                false,
            ),
            (
                Code::Unavailable,
                "uber.cadence.shared.v1.RemoteSyncMatchedError",
                false,
            ),
            (
                Code::Unavailable,
                "uber.cadence.api.v1.StickyWorkerUnavailableError",
                false,
            ),
            (
                Code::ResourceExhausted,
                "uber.cadence.api.v1.ServiceBusyError",
                true,
            ),
            (
                Code::ResourceExhausted,
                "uber.cadence.api.v1.LimitExceededError",
                false,
            ),
        ] {
            assert_eq!(
                is_service_transient(&status_with_test_detail(code, name)),
                retry,
                "{name}"
            );
        }
        let already_started = status_with_test_detail(
            Code::AlreadyExists,
            "uber.cadence.api.v1.WorkflowExecutionAlreadyStartedError",
        );
        assert!(already_started_ok(already_started).is_ok());
        assert!(!is_service_transient(&tonic::Status::aborted(
            "unknown error"
        )));
    }

    #[tokio::test]
    async fn retries_transient_then_stops_on_non_transient() {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let mut calls = 0;
        let res = call_frontend_with_retries(&rx, DEFAULT_START_WF_TIMEOUT, || {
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

    #[tokio::test]
    async fn attempt_deadline_is_terminal() {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let mut attempts = 0;
        let result = call_frontend_with_retries(&rx, Duration::from_millis(1), || {
            attempts += 1;
            std::future::pending()
        })
        .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn shutdown_cancels_inflight_frontend_attempt() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let result = call_frontend_with_retries(&rx, DEFAULT_START_WF_TIMEOUT, || async {
            tx.send_replace(true);
            std::future::pending().await
        })
        .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::Cancelled);
    }

    #[tokio::test]
    async fn malformed_start_payload_is_nacked_with_request_type_metric() {
        use crate::messaging::{BoxFuture, Completer};

        #[derive(Default)]
        struct Completion(Mutex<Vec<bool>>);

        impl Completer for Completion {
            fn complete<'a>(
                &'a self,
                _: &'a Message,
                ack: bool,
            ) -> BoxFuture<'a, Result<(), String>> {
                Box::pin(async move {
                    self.0.lock().unwrap().push(ack);
                    Ok(())
                })
            }
        }

        let completion = Arc::new(Completion::default());
        let sink = Arc::new(RecordingMetricSink::default());
        let (_tx, cancel) = tokio::sync::watch::channel(false);
        let processor = Processor {
            queue_id: "q".into(),
            frontend: CadenceClient::connect_lazy("http://127.0.0.1:1").unwrap(),
            metrics: sink.clone(),
            cancel,
            start_wf_timeout: DEFAULT_START_WF_TIMEOUT,
        };
        processor
            .process_message(Message {
                key: None,
                value: message(0, "thriftrw", vec![]),
                partition: 0,
                offset: 0,
                generation: 0,
                completer: completion.clone(),
            })
            .await;

        assert_eq!(*completion.0.lock().unwrap(), vec![false]);
        let events = sink.events();
        let corrupt = events
            .iter()
            .find(|e| e.name == FAILURE_CORRUPT_MSG)
            .unwrap();
        assert_eq!(
            corrupt.tags[REQUEST_TYPE_TAG],
            "StartWorkflowExecutionAsyncRequest"
        );
        assert!(events.iter().any(|e| e.name == PROCESS_MSG_LATENCY));
        assert!(events.iter().any(|e| e.name == PROCESS_MSG_LATENCY_NS));
    }
}
