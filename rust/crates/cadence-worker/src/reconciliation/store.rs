//! Go `common/reconciliation/store`: scan/fix output entities, the blobstore
//! writer (pagination.Writer + throttle retry) and the blobstore iterator.
use std::sync::Arc;
use std::time::Duration;

use cadence_common::{ExponentialRetryPolicy, Retrier};
use serde::{Deserialize, Serialize};

use super::blobstore::{Blob, Client};
use super::entity::Entity;
use super::invariant::{ManagerCheckResult, ManagerFixResult};

pub const SEPARATOR_TOKEN: &[u8] = b"\r\n";
pub const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RETRIES: usize = 3;
const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(2);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Go `store.Extension`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Extension {
    #[default]
    #[serde(rename = "")]
    Empty,
    #[serde(rename = "skipped")]
    Skipped,
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "fixed")]
    Fixed,
    #[serde(rename = "corrupted")]
    Corrupted,
}

impl Extension {
    pub fn as_str(&self) -> &'static str {
        match self {
            Extension::Empty => "",
            Extension::Skipped => "skipped",
            Extension::Failed => "failed",
            Extension::Fixed => "fixed",
            Extension::Corrupted => "corrupted",
        }
    }
}

/// Go `store.Keys`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Keys {
    #[serde(rename = "UUID")]
    pub uuid: String,
    #[serde(rename = "MinPage")]
    pub min_page: i64,
    #[serde(rename = "MaxPage")]
    pub max_page: i64,
    #[serde(rename = "Extension")]
    pub extension: Extension,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScanOutputEntity<E> {
    #[serde(rename = "Execution")]
    pub execution: E,
    #[serde(rename = "Result")]
    pub result: ManagerCheckResult,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FixOutputEntity<E> {
    #[serde(rename = "Execution")]
    pub execution: E,
    #[serde(rename = "Input")]
    pub input: ScanOutputEntity<E>,
    #[serde(rename = "Result")]
    pub result: ManagerFixResult,
}

pub fn page_number_to_key(uuid: &str, extension: Extension, page: i64) -> String {
    format!("{uuid}_{page}.{}", extension.as_str())
}

/// Go `NewBlobstoreWriter` (`ExecutionWriter`).
pub struct BlobstoreWriter<T> {
    client: Arc<dyn Client>,
    uuid: String,
    extension: Extension,
    flush_threshold: usize,
    entities: Vec<T>,
    current_page: i64,
    flushed_pages: Vec<i64>,
}

impl<T: Serialize> BlobstoreWriter<T> {
    pub fn new(
        uuid: String,
        extension: Extension,
        client: Arc<dyn Client>,
        flush_threshold: usize,
    ) -> Self {
        Self {
            client,
            uuid,
            extension,
            flush_threshold,
            entities: Vec::new(),
            current_page: 0,
            flushed_pages: Vec::new(),
        }
    }

    pub async fn add(&mut self, e: T) -> Result<(), String> {
        self.entities.push(e);
        if self.entities.len() <= self.flush_threshold {
            return Ok(());
        }
        self.flush_page().await
    }

    /// Go `Flush` (`FlushIfNotEmpty`).
    pub async fn flush(&mut self) -> Result<(), String> {
        if self.entities.is_empty() {
            return Ok(());
        }
        self.flush_page().await
    }

    pub fn flushed_keys(&self) -> Option<Keys> {
        Some(Keys {
            uuid: self.uuid.clone(),
            min_page: *self.flushed_pages.first()?,
            max_page: *self.flushed_pages.last()?,
            extension: self.extension,
        })
    }

    async fn flush_page(&mut self) -> Result<(), String> {
        let key = page_number_to_key(&self.uuid, self.extension, self.current_page);
        let mut body = Vec::new();
        for e in &self.entities {
            body.extend(serde_json::to_vec(e).map_err(|e| e.to_string())?);
            body.extend_from_slice(SEPARATOR_TOKEN);
        }
        let blob = Blob {
            tags: Default::default(),
            body,
        };
        put_with_retry(self.client.clone(), key, blob).await?;
        self.flushed_pages.push(self.current_page);
        self.current_page += 1;
        self.entities.clear();
        Ok(())
    }
}

/// Go `backoff.ThrottleRetry` with all errors retryable: exponential from 2s
/// capped at 30s, at most 3 retries within 2*Timeout.
async fn put_with_retry(client: Arc<dyn Client>, key: String, blob: Blob) -> Result<(), String> {
    let start = tokio::time::Instant::now();
    let mut retry = Retrier::new(
        ExponentialRetryPolicy::new(INITIAL_RETRY_DELAY)
            .with_maximum_interval(MAX_RETRY_DELAY)
            .with_expiration_interval(TIMEOUT * 2)
            .with_maximum_attempts(MAX_RETRIES),
    );
    let mut previous_error = None;
    loop {
        let (c, k, b) = (client.clone(), key.clone(), blob.clone());
        let r =
            match tokio::time::timeout(TIMEOUT, tokio::task::spawn_blocking(move || c.put(&k, &b)))
                .await
            {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("context deadline exceeded".into()),
            };
        let err = match r {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let Some(delay) = retry.next_backoff_at(&mut rand::thread_rng(), start.elapsed()) else {
            return Err(previous_error.unwrap_or(err));
        };
        previous_error = Some(err);
        tokio::time::sleep(delay).await;
    }
}

/// Go `NewBlobstoreIterator` (`ScanOutputIterator`).
pub struct BlobstoreIterator<E> {
    client: Arc<dyn Client>,
    keys: Keys,
    next_page: Option<i64>,
    buffered: std::collections::VecDeque<ScanOutputEntity<E>>,
    pending_err: Option<String>,
}

impl<E: Entity> BlobstoreIterator<E> {
    pub fn new(client: Arc<dyn Client>, keys: Keys) -> Self {
        let mut it = Self {
            client,
            next_page: Some(keys.min_page),
            keys,
            buffered: Default::default(),
            pending_err: None,
        };
        it.advance();
        it
    }

    /// Go pagination.Iterator: fetch pages until one yields entities or the
    /// pages run out; a fetch error is surfaced by the next `next()`.
    fn advance(&mut self) {
        while self.buffered.is_empty() && self.pending_err.is_none() {
            let Some(index) = self.next_page else { return };
            match fetch_page::<E>(&*self.client, &self.keys, index) {
                Ok(entities) => {
                    self.buffered.extend(entities);
                    self.next_page = if index + 1 > self.keys.max_page {
                        None
                    } else {
                        Some(index + 1)
                    };
                }
                Err(e) => self.pending_err = Some(e),
            }
        }
    }

    /// Go `HasNext() == (nextError == nil)`: a fetch error or the end of the
    /// pages ends iteration silently.
    pub fn has_next(&self) -> bool {
        !self.buffered.is_empty()
    }

    pub fn next_entity(&mut self) -> Result<Option<ScanOutputEntity<E>>, String> {
        if let Some(e) = &self.pending_err {
            return Err(e.clone());
        }
        let item = self.buffered.pop_front();
        self.advance();
        if item.is_none() {
            return Err("iterator has reached end".into());
        }
        Ok(item)
    }
}

fn fetch_page<E: Entity>(
    client: &dyn Client,
    keys: &Keys,
    index: i64,
) -> Result<Vec<ScanOutputEntity<E>>, String> {
    let blob = client.get(&page_number_to_key(&keys.uuid, keys.extension, index))?;
    let mut out = Vec::new();
    for part in split(&blob.body, SEPARATOR_TOKEN) {
        if part.is_empty() {
            continue;
        }
        let soe: ScanOutputEntity<E> = serde_json::from_slice(part).map_err(|e| e.to_string())?;
        soe.execution.validate()?;
        out.push(soe);
    }
    Ok(out)
}

fn split<'a>(data: &'a [u8], sep: &[u8]) -> Vec<&'a [u8]> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i + sep.len() <= data.len() {
        if &data[i..i + sep.len()] == sep {
            out.push(&data[start..i]);
            i += sep.len();
            start = i;
        } else {
            i += 1;
        }
    }
    out.push(&data[start..]);
    out
}

#[cfg(test)]
mod tests {
    use super::super::blobstore::FileClient;
    use super::super::entity::{CurrentExecution, Execution};
    use super::super::invariant::CheckResultType;
    use super::*;

    #[test]
    fn blob_iterator_retains_the_terminal_fetch_error() {
        let dir = std::env::temp_dir().join(format!("recon-{}", uuid::Uuid::new_v4()));
        let client = Arc::new(FileClient::new(dir.to_str()).unwrap());
        let mut iterator = BlobstoreIterator::<super::super::entity::ConcreteExecution>::new(
            client,
            Keys::default(),
        );
        assert!(!iterator.has_next());
        let error = iterator.next_entity().unwrap_err();
        assert_ne!(error, "iterator has reached end");
        assert_eq!(iterator.next_entity().unwrap_err(), error);
        std::fs::remove_dir(dir).unwrap();
    }

    struct FailingClient(std::sync::atomic::AtomicUsize);

    impl Client for FailingClient {
        fn put(&self, _key: &str, _blob: &Blob) -> Result<(), String> {
            let attempt = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            Err(format!("write {attempt}"))
        }

        fn get(&self, _key: &str) -> Result<Blob, String> {
            unreachable!()
        }

        fn exists(&self, _key: &str) -> Result<bool, String> {
            unreachable!()
        }

        fn delete(&self, _key: &str) -> Result<(), String> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn blob_flush_exhausts_three_retries_and_returns_the_previous_error() {
        let client = Arc::new(FailingClient(0.into()));
        let blob = Blob {
            tags: Default::default(),
            body: Vec::new(),
        };
        assert_eq!(
            put_with_retry(client.clone(), "page".into(), blob).await,
            Err("write 3".into())
        );
        assert_eq!(client.0.load(std::sync::atomic::Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn writer_iterator_roundtrip() {
        let dir = std::env::temp_dir().join(format!("recon-{}", uuid::Uuid::new_v4()));
        let client: Arc<dyn Client> =
            Arc::new(FileClient::new(Some(dir.to_str().unwrap())).unwrap());
        let mut w = BlobstoreWriter::new("u".into(), Extension::Corrupted, client.clone(), 2);
        assert!(w.flushed_keys().is_none());
        for i in 0..7 {
            let e = CurrentExecution {
                current_run_id: "c".into(),
                execution: Execution {
                    shard_id: i,
                    domain_id: "d".into(),
                    workflow_id: "w".into(),
                    run_id: "r".into(),
                    state: 1,
                },
            };
            let r = ManagerCheckResult {
                check_result_type: CheckResultType::Corrupted,
                determining_invariant_type: None,
                check_results: None,
            };
            w.add(ScanOutputEntity {
                execution: e,
                result: r,
            })
            .await
            .unwrap();
        }
        w.flush().await.unwrap();
        let keys = w.flushed_keys().unwrap();
        assert_eq!((keys.min_page, keys.max_page), (0, 2));
        assert!(dir.join("u_0.corrupted").exists());
        let mut it = BlobstoreIterator::<CurrentExecution>::new(client, keys);
        let mut n = 0;
        while it.has_next() {
            assert_eq!(
                it.next_entity()
                    .unwrap()
                    .unwrap()
                    .execution
                    .execution
                    .shard_id,
                n
            );
            n += 1;
        }
        assert_eq!(n, 7);
        let _ = std::fs::remove_dir_all(dir);
    }
}
