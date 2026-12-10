//! Port of Go `common/messaging` consumer side used by the Worker (indexer,
//! domain replicator).

pub mod ack_manager;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(not(feature = "kafka"))]
#[path = "kafka_disabled.rs"]
pub mod kafka;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Completes (acks or nacks) a consumed message (Go `consumerHandlerImpl.completeMessage`).
pub trait Completer: Send + Sync {
    fn complete<'a>(&'a self, msg: &'a Message, ack: bool) -> BoxFuture<'a, Result<(), String>>;
}

/// Go `messaging.Message`.
#[derive(Clone)]
pub struct Message {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub partition: i32,
    pub offset: i64,
    /// Consumer-group generation the message was received in.
    pub generation: i64,
    pub completer: Arc<dyn Completer>,
}

impl std::fmt::Debug for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message")
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .finish()
    }
}

impl Message {
    pub async fn ack(&self) -> Result<(), String> {
        self.completer.complete(self, true).await
    }

    pub async fn nack(&self) -> Result<(), String> {
        self.completer.complete(self, false).await
    }
}

/// Completer that does nothing (tests).
pub struct NoopCompleter;

impl Completer for NoopCompleter {
    fn complete<'a>(&'a self, _msg: &'a Message, _ack: bool) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}
