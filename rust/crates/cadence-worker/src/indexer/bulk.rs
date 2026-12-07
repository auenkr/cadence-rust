//! Bulk processors behind Go `es.GenericClient.RunBulkProcessor`.
//!
//! * v6/v7: port of olivere/elastic v7.0.21 `BulkProcessor` (per-worker buffers,
//!   action/size thresholds, flush ticker, `RetryNotify` with the exponential
//!   backoff, per-item retry codes 408/429/503/507, failed requests kept buffered,
//!   wait for an active connection after network errors).
//! * os2: port of opensearchutil `BulkIndexer` as wrapped by Go `os2/client_bulk.go`
//!   (no retries, one after-callback per item).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value as Json};
use tokio::sync::mpsc;

use crate::messaging::BoxFuture;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestType {
    Index,
    Delete,
    Create,
}

/// Go `bulk.GenericBulkableAddRequest` plus the Kafka key Go recovers from the request source.
#[derive(Clone, Debug, PartialEq)]
pub struct BulkRequest {
    pub request_type: RequestType,
    pub index: String,
    pub doc_type: String,
    pub id: String,
    pub version: i64,
    pub version_type: String,
    pub doc: Option<BTreeMap<String, Json>>,
    /// Go `ESProcessorImpl.retrieveKafkaKey`.
    pub key: String,
}

impl BulkRequest {
    /// NDJSON lines (olivere `Source()` for v6/v7, opensearchutil meta for os2).
    pub fn lines(&self, version: &str) -> Vec<String> {
        let typed = version == "v6";
        let mut meta = serde_json::Map::new();
        meta.insert("_index".into(), json!(self.index));
        if typed && !self.doc_type.is_empty() {
            meta.insert("_type".into(), json!(self.doc_type));
        }
        meta.insert("_id".into(), json!(self.id));
        let action = match self.request_type {
            // olivere/opensearchutil delete items carry no version.
            RequestType::Delete => "delete",
            RequestType::Index => {
                meta.insert("version".into(), json!(self.version));
                meta.insert("version_type".into(), json!(self.version_type));
                "index"
            }
            RequestType::Create => {
                meta.insert("version_type".into(), json!("internal"));
                "create"
            }
        };
        let mut out = vec![json!({ action: Json::Object(meta) }).to_string()];
        if self.request_type != RequestType::Delete {
            out.push(serde_json::to_string(&self.doc).unwrap_or_else(|_| "null".into()));
        }
        out
    }

    fn size(&self, version: &str) -> usize {
        self.lines(version).iter().map(|l| l.len() + 1).sum()
    }
}

/// Go `bulk.GenericError`. `-1` is olivere's unknown status (network errors).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenericError {
    pub status: i32,
    pub details: String,
}

/// One bulk response item (Go `GenericBulkResponseItem`).
#[derive(Clone, Debug, PartialEq)]
pub struct ItemResult {
    pub status: i32,
    pub error: Option<Json>,
}

/// After callback: original requests, per-request item results (may be shorter
/// than the requests after a partial retry) or the request-level error.
pub type AfterFn = Arc<
    dyn Fn(Vec<BulkRequest>, Result<Vec<ItemResult>, GenericError>) -> BoxFuture<'static, ()>
        + Send
        + Sync,
>;

#[derive(Clone, Debug)]
pub struct BulkParams {
    pub name: String,
    pub num_workers: usize,
    pub bulk_actions: i64,
    pub bulk_size: i64,
    pub flush_interval: Duration,
}

/// Async HTTP endpoint built like Go `NewGenericClient` (`url`, basic auth, custom headers).
#[derive(Clone)]
pub struct EsEndpoint {
    pub base: String,
    pub version: String,
    username: String,
    password: String,
    headers: Vec<(String, String)>,
    http: reqwest::Client,
}

impl EsEndpoint {
    pub fn from_config(
        cfg: &cadence_service_core::config::ElasticSearchConfig,
    ) -> Result<Self, String> {
        let version = if cfg.version.is_empty() {
            "v6"
        } else {
            cfg.version.as_str()
        };
        if !matches!(version, "v6" | "v7" | "os2") {
            return Err(format!("not supported ElasticSearch version: {version}"));
        }
        let scheme = if cfg.url.scheme.is_empty() {
            "http"
        } else {
            cfg.url.scheme.as_str()
        };
        Ok(Self {
            base: format!(
                "{scheme}://{}{}",
                cfg.url.host,
                cfg.url.path.trim_end_matches('/')
            ),
            version: version.into(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            headers: cfg
                .custom_headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            http: reqwest::Client::builder()
                .build()
                .map_err(|e| e.to_string())?,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if !self.username.is_empty() {
            req = req.basic_auth(&self.username, Some(&self.password));
        }
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        req
    }

    /// POST `_bulk`. Returns the decoded items or a `(status, conn_error, message)` failure.
    async fn bulk(&self, body: String) -> Result<(bool, Vec<ItemResult>), (i32, bool, String)> {
        let resp = self
            .request(reqwest::Method::POST, "/_bulk")
            .header("Content-Type", "application/x-ndjson")
            .body(body)
            .send()
            .await
            .map_err(|e| (-1, true, e.to_string()))?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| (-1, true, e.to_string()))?;
        if !status.is_success() {
            return Err((
                i32::from(status.as_u16()),
                false,
                format!("elastic: Error {} : {text}", status.as_u16()),
            ));
        }
        let v: Json = serde_json::from_str(&text).map_err(|e| (-1, false, e.to_string()))?;
        let errors = v.get("errors").and_then(Json::as_bool).unwrap_or(false);
        let items = v
            .get("items")
            .and_then(Json::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|item| {
                        let inner = item
                            .as_object()
                            .and_then(|o| o.values().next())
                            .cloned()
                            .unwrap_or(Json::Null);
                        ItemResult {
                            status: inner.get("status").and_then(Json::as_i64).unwrap_or(0) as i32,
                            error: inner.get("error").cloned(),
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok((errors, items))
    }

    async fn healthy(&self) -> bool {
        let r = self
            .request(reqwest::Method::HEAD, "/")
            .timeout(Duration::from_secs(3))
            .send()
            .await;
        matches!(r, Ok(r) if r.status().is_success())
    }
}

/// olivere `defaultRetryItemStatusCodes`.
const RETRY_ITEM_STATUS_CODES: [i32; 4] = [408, 429, 503, 507];

/// Go `bulk.NewExponentialBackoff(200ms, 20s)` (olivere `ExponentialBackoff.Next`).
fn backoff_next(retry: u32) -> Option<Duration> {
    let (initial, max) = (200.0_f64, 20_000.0_f64);
    let r = 1.0 + rand::random::<f64>();
    let m = (r * initial * 2f64.powi(retry as i32)).min(max);
    if m >= max {
        return None;
    }
    Some(Duration::from_millis(m as u64))
}

enum Cmd {
    Add(Box<BulkRequest>),
    Flush(tokio::sync::oneshot::Sender<()>),
}

/// Go `bulk.GenericBulkProcessor`.
pub struct BulkProcessor {
    senders: Vec<mpsc::Sender<Cmd>>,
    next: std::sync::atomic::AtomicUsize,
    tasks: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    os2: bool,
}

impl BulkProcessor {
    pub fn start(endpoint: EsEndpoint, params: BulkParams, after: AfterFn) -> Arc<Self> {
        let os2 = endpoint.version == "os2";
        let workers = params.num_workers.max(1);
        let mut senders = Vec::with_capacity(workers);
        let mut tasks = Vec::with_capacity(workers);
        for _ in 0..workers {
            let (tx, rx) = mpsc::channel::<Cmd>(1);
            senders.push(tx);
            let w = Worker {
                endpoint: endpoint.clone(),
                params: params.clone(),
                after: after.clone(),
                buf: Vec::new(),
                size: 0,
            };
            tasks.push(tokio::spawn(w.run(rx)));
        }
        let senders_for_tick = senders.clone();
        let interval = params.flush_interval;
        if !interval.is_zero() {
            tasks.push(tokio::spawn(async move {
                let mut t = tokio::time::interval(interval);
                t.tick().await;
                loop {
                    t.tick().await;
                    for s in &senders_for_tick {
                        let (ack, done) = tokio::sync::oneshot::channel();
                        if s.send(Cmd::Flush(ack)).await.is_err() {
                            return;
                        }
                        let _ = done.await;
                    }
                }
            }));
        }
        Arc::new(Self {
            senders,
            next: Default::default(),
            tasks: std::sync::Mutex::new(tasks),
            os2,
        })
    }

    /// Go `Add`. Workers share one request queue in olivere; round-robin gives the same distribution.
    pub async fn add(&self, req: BulkRequest) {
        let i = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % self.senders.len();
        let _ = self.senders[i].send(Cmd::Add(Box::new(req))).await;
    }

    pub fn is_os2(&self) -> bool {
        self.os2
    }

    /// Go `Stop`: flushes outstanding requests and stops the workers.
    pub async fn stop(&self) {
        for s in &self.senders {
            let (ack, done) = tokio::sync::oneshot::channel();
            if s.send(Cmd::Flush(ack)).await.is_ok() {
                let _ = done.await;
            }
        }
        let tasks: Vec<_> =
            std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}

struct Worker {
    endpoint: EsEndpoint,
    params: BulkParams,
    after: AfterFn,
    buf: Vec<BulkRequest>,
    size: i64,
}

impl Worker {
    async fn run(mut self, mut rx: mpsc::Receiver<Cmd>) {
        loop {
            let cmd = rx.recv().await;
            match cmd {
                Some(Cmd::Add(req)) => {
                    self.size += req.size(&self.endpoint.version) as i64;
                    self.buf.push(*req);
                    if self.commit_required() {
                        self.commit().await;
                    }
                }
                Some(Cmd::Flush(ack)) => {
                    if !self.buf.is_empty() {
                        self.commit().await;
                    }
                    let _ = ack.send(());
                }
                None => {
                    if !self.buf.is_empty() {
                        self.commit().await;
                    }
                    return;
                }
            }
        }
    }

    fn commit_required(&self) -> bool {
        let p = &self.params;
        if self.endpoint.version == "os2" {
            // opensearchutil default FlushBytes 5MB.
            return self.size >= 5 * 1024 * 1024;
        }
        (p.bulk_actions >= 0 && self.buf.len() as i64 >= p.bulk_actions)
            || (p.bulk_size >= 0 && self.size >= p.bulk_size)
    }

    fn body(&self, reqs: &[BulkRequest]) -> String {
        let mut body = String::with_capacity(self.size as usize);
        for r in reqs {
            for l in r.lines(&self.endpoint.version) {
                body.push_str(&l);
                body.push('\n');
            }
        }
        body
    }

    async fn commit(&mut self) {
        if self.endpoint.version == "os2" {
            return self.commit_os2().await;
        }
        let reqs = self.buf.clone();
        let mut retry = 0u32;
        let mut last_items: Option<Vec<ItemResult>>;
        let outcome: Result<(), (i32, bool, String)> = loop {
            let attempt = self.buf.clone();
            let res = self.endpoint.bulk(self.body(&attempt)).await;
            let err = match res {
                Ok((errors, items)) => {
                    // Do succeeded: the service is reset.
                    self.buf.clear();
                    self.size = 0;
                    let mut retry_err = None;
                    if errors {
                        for (i, item) in items.iter().enumerate() {
                            if RETRY_ITEM_STATUS_CODES.contains(&item.status) {
                                if let Some(r) = attempt.get(i) {
                                    self.size += r.size(&self.endpoint.version) as i64;
                                    self.buf.push(r.clone());
                                }
                                retry_err = Some((
                                    -1,
                                    false,
                                    "elastic: uncommitted bulk response items".to_string(),
                                ));
                            }
                        }
                    }
                    last_items = Some(items);
                    match retry_err {
                        None => break Ok(()),
                        Some(e) => e,
                    }
                }
                Err(e) => {
                    last_items = None;
                    e
                }
            };
            retry += 1;
            match backoff_next(retry) {
                Some(d) => {
                    eprintln!(
                        "elastic: bulk processor {:?} failed but may retry: {}",
                        self.params.name, err.2
                    );
                    tokio::time::sleep(d).await;
                }
                None => break Err(err),
            }
        };
        let result = match (&outcome, last_items) {
            (Ok(()), Some(items)) => Ok(items),
            (Err((status, _, msg)), _) => Err(GenericError {
                status: *status,
                details: msg.clone(),
            }),
            (Ok(()), None) => Ok(Vec::new()),
        };
        if let Err((_, _, msg)) = &outcome {
            eprintln!(
                "elastic: bulk processor {:?} failed: {msg}",
                self.params.name
            );
        }
        (self.after)(reqs, result).await;
        if let Err((_, true, _)) = outcome {
            // olivere: back pressure until a health check finds an active connection.
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                if self.endpoint.healthy().await {
                    break;
                }
            }
        }
    }

    /// opensearchutil flush: no retry; failed items and transport errors report per item.
    async fn commit_os2(&mut self) {
        let reqs = std::mem::take(&mut self.buf);
        self.size = 0;
        match self.endpoint.bulk(self.body(&reqs)).await {
            Ok((_, items)) => {
                for (i, r) in reqs.into_iter().enumerate() {
                    let item = items.get(i).cloned().unwrap_or(ItemResult {
                        status: 0,
                        error: None,
                    });
                    let failed = item.error.is_some() || item.status > 201;
                    let result = if failed {
                        Err(GenericError {
                            status: item.status,
                            details: String::new(),
                        })
                    } else {
                        Ok(vec![item])
                    };
                    (self.after)(vec![r], result).await;
                }
            }
            Err((_, _, msg)) => {
                for r in reqs {
                    (self.after)(
                        vec![r],
                        Err(GenericError {
                            status: 0,
                            details: msg.clone(),
                        }),
                    )
                    .await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(t: RequestType) -> BulkRequest {
        BulkRequest {
            request_type: t,
            index: "idx".into(),
            doc_type: "_doc".into(),
            id: "w~r".into(),
            version: 3,
            version_type: "external".into(),
            doc: if t == RequestType::Delete {
                None
            } else {
                Some(BTreeMap::from([("KafkaKey".into(), json!("0-1"))]))
            },
            key: "0-1".into(),
        }
    }

    #[test]
    fn wire_lines_follow_es_version() {
        assert_eq!(
            req(RequestType::Index).lines("v7"),
            vec![
                r#"{"index":{"_id":"w~r","_index":"idx","version":3,"version_type":"external"}}"#
                    .to_string(),
                r#"{"KafkaKey":"0-1"}"#.to_string()
            ]
        );
        assert!(req(RequestType::Index).lines("v6")[0].contains(r#""_type":"_doc""#));
        assert!(req(RequestType::Create).lines("v7")[0].contains(r#""version_type":"internal""#));
        assert!(!req(RequestType::Create).lines("v7")[0].contains(r#""version":"#));
        assert_eq!(
            req(RequestType::Delete).lines("os2"),
            vec![r#"{"delete":{"_id":"w~r","_index":"idx"}}"#.to_string()]
        );
    }

    #[test]
    fn backoff_gives_up_at_max() {
        assert!(backoff_next(1).is_some());
        assert!(backoff_next(7).is_none());
    }
}
